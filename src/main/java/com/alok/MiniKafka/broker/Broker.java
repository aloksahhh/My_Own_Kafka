package com.alok.MiniKafka.broker;

import com.alok.MiniKafka.model.Topic;

import java.util.HashMap;
import java.util.Map;

public class Broker {

    private Map<String, Topic> topics;

    public Broker(){
        this.topics = new HashMap<>();
    }

    public void createTopic(String topicName, int noOfPartitions){

        if(topics.containsKey(topicName)){
            System.out.println("Topic already exists"+topicName);
            return;
        }
        Topic topic = new Topic(topicName,noOfPartitions);

        topics.put(topicName,topic);

        System.out.println("Topic created:"+topicName);
    }

    public Topic getTopic(String topicName){
        return topics.get(topicName);
    }

    public Map<String,Topic> getAllTopics(){
        return topics;
    }
}
