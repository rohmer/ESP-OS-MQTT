#pragma once
#include <mqtt/Mqtt.h>
#include <algorithm>
#include <deque>
#include <mutex>
#include <string>
#include <vector>

// A small independent MQTT3.1.1 broker fixture. The implementation under test
// is the real private coreMQTT state machine, not a mocked protocol client.
class ScriptedBroker final:public mqtt::Transport {
    std::mutex mutex_;
    std::vector<std::uint8_t> input_;
    std::deque<std::uint8_t> output_;
    void queue(std::initializer_list<std::uint8_t> bytes){output_.insert(output_.end(),bytes);}
    void process(){
        while(input_.size()>1){std::size_t length=0,scale=1,at=1;bool done=false;
            for(unsigned i=0;i<4&&at<input_.size();++i){auto b=input_[at++];length+=(b&127)*scale;scale*=128;if(!(b&128)){done=true;break;}}
            if(!done||input_.size()<at+length)return;
            std::vector<std::uint8_t> body(input_.begin()+at,input_.begin()+at+length);auto type=input_[0];input_.erase(input_.begin(),input_.begin()+at+length);
            auto id=[&](std::size_t offset){return static_cast<std::uint16_t>((body.at(offset)<<8)|body.at(offset+1));};
            if(type==0x10){++connects;valid=valid&&body.size()>=10&&body[0]==0&&body[1]==4&&body[2]=='M'&&body[3]=='Q'&&body[4]=='T'&&body[5]=='T'&&body[6]==4&&(body[7]&2);
                if(!dropAcks)queue({0x20,2,static_cast<std::uint8_t>(sessionPresent),connack});}
            else if(type==0x82){++subscriptions;const auto packet=id(0);if(!dropAcks)queue({0x90,3,static_cast<std::uint8_t>(packet>>8),static_cast<std::uint8_t>(packet),suback==255?body.back():suback});}
            else if((type&0xf0)==0x30){++publishes;const auto topicSize=id(0);lastTopic.assign(reinterpret_cast<const char*>(body.data()+2),topicSize);std::size_t offset=2+topicSize;std::uint16_t packet{};
                if((type&6)==2){packet=id(offset);offset+=2;}lastPayload.assign(body.begin()+offset,body.end());
                if(packet&&!dropAcks){if(wrongAck)++packet;queue({0x40,2,static_cast<std::uint8_t>(packet>>8),static_cast<std::uint8_t>(packet)});}}
            else if(type==0xa2){++unsubscriptions;const auto packet=id(0);if(!dropAcks)queue({0xb0,2,static_cast<std::uint8_t>(packet>>8),static_cast<std::uint8_t>(packet)});}
            else if(type==0xc0){++pings;if(!dropAcks)queue({0xd0,0});}
            else if(type==0x40){++incomingAcks;lastAck=id(0);}
            else if(type==0xe0){++disconnects;}
            else valid=false;
        }
    }
public:
    bool closed{},verified{true},valid{true},dropAcks{},wrongAck{},sessionPresent{};
    std::uint8_t connack{},suback{255};std::size_t sendFragment{3},receiveFragment{2};
    unsigned connects{},publishes{},subscriptions{},unsubscriptions{},pings{},disconnects{},incomingAcks{};
    std::uint16_t lastAck{};std::string lastTopic;std::vector<std::uint8_t> lastPayload;
    std::int32_t send(mqtt::Bytes bytes)noexcept override {std::lock_guard guard(mutex_);if(closed)return -1;auto count=(std::min)(bytes.size(),sendFragment);input_.insert(input_.end(),bytes.begin(),bytes.begin()+count);process();return static_cast<std::int32_t>(count);}
    std::int32_t receive(std::span<std::uint8_t> bytes)noexcept override{std::lock_guard guard(mutex_);if(closed)return -1;auto count=(std::min)({bytes.size(),output_.size(),receiveFragment});for(std::size_t i=0;i<count;++i){bytes[i]=output_.front();output_.pop_front();}return static_cast<std::int32_t>(count);}
    bool secure()const noexcept override{return verified;}
    void close()noexcept override{std::lock_guard guard(mutex_);closed=true;}
    void inject(mqtt::Bytes bytes){std::lock_guard guard(mutex_);output_.insert(output_.end(),bytes.begin(),bytes.end());}
    void message(std::string_view topic,mqtt::Bytes payload,std::uint16_t id=0){std::lock_guard guard(mutex_);const auto size=2+topic.size()+payload.size()+(id?2:0);queue({static_cast<std::uint8_t>(id?0x32:0x30)});std::size_t left=size;do{auto b=static_cast<std::uint8_t>(left%128);left/=128;if(left)b|=128;queue({b});}while(left);
        queue({static_cast<std::uint8_t>(topic.size()>>8),static_cast<std::uint8_t>(topic.size())});output_.insert(output_.end(),topic.begin(),topic.end());if(id)queue({static_cast<std::uint8_t>(id>>8),static_cast<std::uint8_t>(id)});output_.insert(output_.end(),payload.begin(),payload.end());}
};
