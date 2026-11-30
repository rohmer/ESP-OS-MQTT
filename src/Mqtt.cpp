#include <mqtt/Mqtt.h>
#include <Grasp.h>
#include <core_mqtt.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <limits>
#ifdef ESP_PLATFORM
#include <esp_timer.h>
#include <freertos/FreeRTOS.h>
#include <freertos/task.h>
#else
#include <thread>
#endif

struct NetworkContext {mqtt::ClientImpl* owner;};
namespace mqtt {
namespace {
std::uint32_t now() noexcept {
#ifdef ESP_PLATFORM
    return static_cast<std::uint32_t>(esp_timer_get_time()/1000);
#else
    return static_cast<std::uint32_t>(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count());
#endif
}
void pause() noexcept {
#ifdef ESP_PLATFORM
    vTaskDelay(1);
#else
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
#endif
}
bool timeout(std::uint32_t n)noexcept{return n>0&&n<=120000;}
bool utf8(std::string_view s,bool empty=false)noexcept{
    if((s.empty()&&!empty)||s.size()>65535)return false;
    for(std::size_t i=0;i<s.size();){auto c=static_cast<unsigned char>(s[i++]);std::uint32_t cp=c,min=0;unsigned extra=0;
        if(c>=0xc2&&c<=0xdf){cp&=31;extra=1;min=0x80;}else if(c>=0xe0&&c<=0xef){cp&=15;extra=2;min=0x800;}else if(c>=0xf0&&c<=0xf4){cp&=7;extra=3;min=0x10000;}else if(c>=0x80)return false;
        for(unsigned n=0;n<extra;++n){if(i==s.size())return false;auto b=static_cast<unsigned char>(s[i++]);if((b&0xc0)!=0x80)return false;cp=(cp<<6)|(b&63);}
        if(cp<min||cp>0x10ffff||(cp>=0xd800&&cp<=0xdfff)||(cp>=0xfdd0&&cp<=0xfdef)||cp<32||(cp>=127&&cp<=159)||(cp&0xffff)==0xfffe||(cp&0xffff)==0xffff)return false;
    }return true;
}
bool topic(std::string_view text,bool filter)noexcept{
    if(!utf8(text))return false;
    for(std::size_t i=0;i<text.size();++i){if(text[i]=='#'){if(!filter||i+1!=text.size()||(i&&text[i-1]!='/'))return false;}
        if(text[i]=='+'){if(!filter||(i&&text[i-1]!='/')||(i+1<text.size()&&text[i+1]!='/'))return false;}}
    return true;
}
}
struct ClientImpl {
    MQTTContext_t context{};NetworkContext network{this};Transport* transport{};
    grasp::Buffer buffer;std::array<MQTTPubAckInfo_t,16> outgoing{},incoming{};
    MessageCallback callback{};void* callbackContext{};
    std::atomic_bool connected{false};bool busy{},deadlineActive{},expired{},ack{},refused{},violation{};
    std::uint32_t started{},duration{};std::uint16_t expectedId{};std::uint8_t expectedType{},requestedQos{};
    void begin(std::uint32_t ms)noexcept{started=now();duration=ms;deadlineActive=true;expired=ack=refused=violation=false;expectedId=0;expectedType=0;}
    bool elapsed()noexcept{if(deadlineActive&&static_cast<std::uint32_t>(now()-started)>=duration){expired=true;return true;}return false;}
    void close()noexcept{connected.store(false,std::memory_order_release);if(transport)transport->close();transport=nullptr;}
    Result failure(MQTTStatus_t code)noexcept{
        const auto e=violation?Error::Protocol:expired||code==MQTTKeepAliveTimeout?Error::Timeout:code==MQTTNoMemory?Error::NoMemory:code==MQTTSendFailed||code==MQTTRecvFailed?Error::Transport:code==MQTTServerRefused?Error::BrokerRefused:Error::Protocol;
        close();return {e,static_cast<int>(code),expectedId};
    }
    static std::int32_t send(NetworkContext_t* network,const void* data,std::size_t count)noexcept{
        auto& p=*network->owner;if(!p.transport||p.elapsed())return -1;
        auto result=p.transport->send({static_cast<const std::uint8_t*>(data),count});
        if(result==0)pause();
        if(result>0&&static_cast<std::size_t>(result)>count)return -1;
        return result;
    }
    static std::int32_t receive(NetworkContext_t* network,void* data,std::size_t count)noexcept{
        auto& p=*network->owner;if(!p.transport)return -1;
        if(p.elapsed())return 0;
        auto result=p.transport->receive({static_cast<std::uint8_t*>(data),count});
        if(result==0)pause();
        if(result>0&&static_cast<std::size_t>(result)>count)return -1;
        // Refuse oversized frames before coreMQTT's discard/drain path. Reuse
        // its fixed-header parser instead of maintaining another wire decoder.
        if(result>0&&data==p.context.networkBuffer.pBuffer+p.context.index){
            const auto available=p.context.index+static_cast<std::size_t>(result);
            MQTTPacketInfo_t packet{};
            if(MQTT_ProcessIncomingPacketTypeAndLength(p.context.networkBuffer.pBuffer,&available,&packet)==MQTTSuccess&&
               packet.remainingLength+packet.headerLength>p.buffer.size()){p.violation=true;return -1;}
        }
        return result;
    }
    static void event(MQTTContext_t* context,MQTTPacketInfo_t* packet,MQTTDeserializedInfo_t* info)noexcept{
        auto& p=*context->transportInterface.pNetworkContext->owner;
        if((packet->type&0xf0)==MQTT_PACKET_TYPE_PUBLISH){
            const auto* pub=info->pPublishInfo;
            if(!pub||pub->qos>MQTTQoS1||!topic({pub->pTopicName,pub->topicNameLength},false)){p.violation=true;return;}
            if(p.callback)p.callback(p.callbackContext,{{pub->pTopicName,pub->topicNameLength},{static_cast<const std::uint8_t*>(pub->pPayload),pub->payloadLength},static_cast<QoS>(pub->qos),pub->retain,pub->dup,info->packetIdentifier});
        }else if(packet->type==p.expectedType&&info->packetIdentifier==p.expectedId){
            if(packet->type==MQTT_PACKET_TYPE_SUBACK){std::uint8_t* codes{};std::size_t count{};
                if(MQTT_GetSubAckStatusCodes(packet,&codes,&count)!=MQTTSuccess||count!=1){p.violation=true;return;}
                p.refused=codes[0]==0x80;if(!p.refused&&codes[0]>p.requestedQos){p.violation=true;return;}}
            p.ack=true;
        }
    }
    Result waitAck()noexcept{
        while(!ack){if(elapsed())return failure(MQTTNoDataAvailable);
            auto code=MQTT_ProcessLoop(&context);
            if(violation)return failure(MQTTBadResponse);
            if(code!=MQTTSuccess&&code!=MQTTNoDataAvailable&&code!=MQTTNeedMoreBytes&&code!=MQTTServerRefused)return failure(code);
}
        return {refused?Error::BrokerRefused:Error::None,refused?static_cast<int>(MQTTServerRefused):0,expectedId};
    }
};
namespace {
struct Operation {ClientImpl& impl;explicit Operation(ClientImpl& p)noexcept:impl(p){p.busy=true;}~Operation(){impl.busy=false;impl.deadlineActive=false;}};
Result available(ClientImpl* p)noexcept{if(!p||!p->connected.load(std::memory_order_acquire))return {Error::NotConnected};if(p->busy)return {Error::Reentrant};return {};}
}
Client::~Client()noexcept{if(impl_){if(impl_->busy)std::abort();impl_->close();grasp::destroy(impl_);}}
bool Client::connected()const noexcept{return impl_&&impl_->connected.load(std::memory_order_acquire);}
Result Client::connect(Transport& transport,const ConnectOptions& connect,MessageCallback callback,void* callbackContext,const ClientOptions& options)noexcept{
    if(impl_&&impl_->busy)return {Error::Reentrant};
    if(connected())return {Error::AlreadyConnected};
    if(!utf8(connect.clientId)||connect.clientId.size()>128||!utf8(connect.username,true)||connect.username.size()>128||connect.password.size()>1024||
       (!connect.password.empty()&&connect.username.empty())||!timeout(connect.timeoutMs)||options.networkBufferBytes<256||options.networkBufferBytes>65536||
       connect.clientId.size()+connect.username.size()+connect.password.size()+20>options.networkBufferBytes)return {Error::InvalidArgument};
    if((!connect.username.empty()||!connect.password.empty())&&!transport.secure()&&!connect.allowPlaintextCredentials)return {Error::InsecureCredentials};
    if(impl_)grasp::destroy(impl_);
    impl_=grasp::create<ClientImpl>(grasp::Placement::Internal);
    if(!impl_)return {Error::NoMemory};
    impl_->buffer=grasp::Buffer(options.networkBufferBytes,options.preferExternalBuffer?grasp::Placement::PreferExternal:grasp::Placement::Internal);
    if(impl_->buffer.empty())return {Error::NoMemory};
    impl_->transport=&transport;impl_->callback=callback;impl_->callbackContext=callbackContext;
    Operation operation(*impl_);impl_->begin(connect.timeoutMs);
    TransportInterface_t io{};io.pNetworkContext=&impl_->network;io.send=ClientImpl::send;io.recv=ClientImpl::receive;
    MQTTFixedBuffer_t memory{static_cast<std::uint8_t*>(impl_->buffer.data()),impl_->buffer.size()};
    auto code=MQTT_Init(&impl_->context,&io,now,ClientImpl::event,&memory);
    if(code==MQTTSuccess)code=MQTT_InitStatefulQoS(&impl_->context,impl_->outgoing.data(),impl_->outgoing.size(),impl_->incoming.data(),impl_->incoming.size());
    MQTTConnectInfo_t info{};info.cleanSession=true;info.keepAliveSeconds=connect.keepAliveSeconds;
    info.pClientIdentifier=connect.clientId.data();info.clientIdentifierLength=static_cast<std::uint16_t>(connect.clientId.size());
    info.pUserName=connect.username.empty()?nullptr:connect.username.data();info.userNameLength=static_cast<std::uint16_t>(connect.username.size());
    info.pPassword=connect.password.empty()?nullptr:connect.password.data();info.passwordLength=static_cast<std::uint16_t>(connect.password.size());
    bool session{};if(code==MQTTSuccess)code=MQTT_Connect(&impl_->context,&info,nullptr,connect.timeoutMs,&session);
    if(code!=MQTTSuccess)return impl_->failure(code);
    if(session)return impl_->failure(MQTTBadResponse);
    impl_->connected.store(true,std::memory_order_release);return {};
}
Result Client::publish(std::string_view name,Bytes payload,QoS qos,bool retain,std::uint32_t timeoutMs)noexcept{
    auto result=available(impl_);if(!result)return result;
    if(!topic(name,false)||!timeout(timeoutMs)||(qos!=QoS::AtMostOnce&&qos!=QoS::AtLeastOnce)||payload.size()>impl_->buffer.size()||name.size()+payload.size()+9>impl_->buffer.size())return {Error::InvalidArgument};
    Operation operation(*impl_);impl_->begin(timeoutMs);const auto id=qos==QoS::AtLeastOnce?MQTT_GetPacketId(&impl_->context):std::uint16_t{0};
    impl_->expectedId=id;impl_->expectedType=MQTT_PACKET_TYPE_PUBACK;
    MQTTPublishInfo_t info{};info.qos=static_cast<MQTTQoS_t>(qos);info.retain=retain;info.pTopicName=name.data();info.topicNameLength=static_cast<std::uint16_t>(name.size());info.pPayload=payload.data();info.payloadLength=payload.size();
    const auto code=MQTT_Publish(&impl_->context,&info,id);if(code!=MQTTSuccess)return impl_->failure(code);
    return qos==QoS::AtLeastOnce?impl_->waitAck():Result{};
}
Result Client::subscribe(std::string_view filter,QoS qos,std::uint32_t timeoutMs)noexcept{
    auto result=available(impl_);if(!result)return result;
    if(!topic(filter,true)||!timeout(timeoutMs)||(qos!=QoS::AtMostOnce&&qos!=QoS::AtLeastOnce)||filter.size()+9>impl_->buffer.size())return {Error::InvalidArgument};
    Operation operation(*impl_);impl_->begin(timeoutMs);impl_->expectedId=MQTT_GetPacketId(&impl_->context);impl_->expectedType=MQTT_PACKET_TYPE_SUBACK;impl_->requestedQos=static_cast<std::uint8_t>(qos);
    MQTTSubscribeInfo_t info{};info.qos=static_cast<MQTTQoS_t>(qos);info.pTopicFilter=filter.data();info.topicFilterLength=static_cast<std::uint16_t>(filter.size());
    const auto code=MQTT_Subscribe(&impl_->context,&info,1,impl_->expectedId);if(code!=MQTTSuccess)return impl_->failure(code);return impl_->waitAck();
}
Result Client::unsubscribe(std::string_view filter,std::uint32_t timeoutMs)noexcept{
    auto result=available(impl_);if(!result)return result;
    if(!topic(filter,true)||!timeout(timeoutMs)||filter.size()+8>impl_->buffer.size())return {Error::InvalidArgument};
    Operation operation(*impl_);impl_->begin(timeoutMs);impl_->expectedId=MQTT_GetPacketId(&impl_->context);impl_->expectedType=MQTT_PACKET_TYPE_UNSUBACK;
    MQTTSubscribeInfo_t info{};info.pTopicFilter=filter.data();info.topicFilterLength=static_cast<std::uint16_t>(filter.size());
    const auto code=MQTT_Unsubscribe(&impl_->context,&info,1,impl_->expectedId);if(code!=MQTTSuccess)return impl_->failure(code);return impl_->waitAck();
}
Result Client::poll(std::uint32_t waitMs)noexcept{
    auto result=available(impl_);if(!result)return result;
    if(waitMs>120000)return {Error::InvalidArgument};
    Operation operation(*impl_);impl_->begin(waitMs?waitMs:20);
    do{const auto code=MQTT_ProcessLoop(&impl_->context);if(impl_->violation)return impl_->failure(MQTTBadResponse);
        if(code!=MQTTSuccess&&code!=MQTTNoDataAvailable&&code!=MQTTNeedMoreBytes)return impl_->failure(code);
        if(!waitMs||static_cast<std::uint32_t>(now()-impl_->started)>=waitMs)return {};
    }while(true);
}
Result Client::disconnect(std::uint32_t timeoutMs)noexcept{
    auto result=available(impl_);if(!result)return result;
    if(!timeout(timeoutMs))return {Error::InvalidArgument};
    Operation operation(*impl_);impl_->begin(timeoutMs);const auto code=MQTT_Disconnect(&impl_->context);
    if(code!=MQTTSuccess)return impl_->failure(code);
    impl_->close();return {};
}
std::string_view errorName(Error e)noexcept{switch(e){
#define MQTT_ERROR(x) case Error::x:return #x;
    MQTT_ERROR(None) MQTT_ERROR(InvalidArgument) MQTT_ERROR(NotConnected) MQTT_ERROR(AlreadyConnected) MQTT_ERROR(NoMemory)
    MQTT_ERROR(Transport) MQTT_ERROR(Timeout) MQTT_ERROR(Protocol) MQTT_ERROR(BrokerRefused) MQTT_ERROR(Reentrant) MQTT_ERROR(InsecureCredentials) MQTT_ERROR(Unsupported)
#undef MQTT_ERROR
}return "Unknown";}
} // namespace mqtt
