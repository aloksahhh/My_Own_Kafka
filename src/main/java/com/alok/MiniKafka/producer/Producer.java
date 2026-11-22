package com.alok.MiniKafka.producer;

import com.alok.MiniKafka.broker.Broker;
import com.alok.MiniKafka.model.Message;
import com.alok.MiniKafka.model.Partition;
import com.alok.MiniKafka.model.Topic;

public class Producer {

    private Broker broker;
    private int nextpartition=0;

    public Producer(Broker broker){
        this.broker=broker;
    }

    public void send(String topicName, String content){
        Topic topic = broker.getTopic(topicName);

        if(topic == null){
            System.out.println("Topic not found"+topicName);
            return;
        }

        Message message = new Message(content);

        int partitionIndex= nextpartition % topic.getPartitions().size();

        Partition partition= topic.getPartitions().get(partitionIndex);

        partition.addMessage(message);

        System.out.println("Message sent to partition: " +partition.getPartitionId());
        nextpartition++;
    }

}
