package com.alok.MiniKafka.model;

import java.time.LocalDateTime;
import java.util.UUID;

public class Message {

    private String id;
    private String content;
    private LocalDateTime timestamp;


    public Message(String content){
        this.id= UUID.randomUUID().toString();
        this.content=content;
        this.timestamp=LocalDateTime.now();
    }

    public String getId() {
        return id;
    }

    public String getContent() {
        return content;
    }

    public LocalDateTime getTimestamp() {
        return timestamp;
    }
}
