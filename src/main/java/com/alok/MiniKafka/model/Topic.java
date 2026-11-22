package com.alok.MiniKafka.model;

import java.util.ArrayList;
import java.util.List;

public class Topic {

    private String name;
    private List<Partition> partitions;

    public Topic(String name,int noOfPartitions){
        this.name=name;
        this.partitions = new ArrayList<>();

        for(int i=0;i<noOfPartitions;i++){
            partitions.add(new Partition(i));
        }
    }


    public String getName(){
        return name;
    }

    public List<Partition> getPartitions(){
        return partitions;
    }
}
