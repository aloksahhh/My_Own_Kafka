package com.alok.MiniKafka.group;

import java.util.HashMap;
import java.util.Map;

public class ConsumerGroup {

    private String groupId;
    private Map<String,Integer> offsets;

    public ConsumerGroup(String groupId){
        this.groupId=groupId;
        this.offsets=new HashMap<>();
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
}
