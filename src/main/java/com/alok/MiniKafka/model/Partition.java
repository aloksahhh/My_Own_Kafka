package com.alok.MiniKafka.model;

import java.util.ArrayList;
import java.util.List;

public class Partition {

    private int partitionId;
    private List<Message> messages;

    public Partition(int partitionId){
        this.partitionId=partitionId;
        this.messages= new ArrayList<>();
    }

    public void addMessage(Message message){
        messages.add(message);
    }

    public int getPartitionId(){
        return partitionId;
    }

    public List<Message> getMessages(){
        return messages;
    }
}
