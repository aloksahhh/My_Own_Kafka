package com.alok.MiniKafka.group;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class ConsumerGroup {

    private String groupId;
    private Map<String,Integer> offsets;
    private List<String> consumerIds;

    public ConsumerGroup(String groupId){
        this.groupId=groupId;
        this.offsets=new HashMap<>();
        this.consumerIds= new ArrayList<>();
    }

    public String getGroupId(){
        return groupId;
    }

    public int getOffset(String topicName,int partitionId){
        String key= topicName+ "-" + partitionId;
        return offsets.getOrDefault(key,0);
    }

    public void updateOffset(String topicName,int partitionId,int offset){
        String key = topicName+ "-" +partitionId;
         offsets.put(key,offset);
    }

    public void addConsumer(String consumerId){
        if(!consumerIds.contains(consumerId)){
            consumerIds.add(consumerId);
        };
    }

    public void removeConsumer(String consumerId){
        consumerIds.remove(consumerId);
    }

    public int getTotalConsumers(){
        return consumerIds.size();
    }

    public int getConsumerIndex(String consumerId){
        return consumerIds.indexOf(consumerId);
    }
}
