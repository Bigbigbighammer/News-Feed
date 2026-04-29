package com.newsfeed.fanout.repository;

import org.springframework.data.neo4j.core.Neo4jTemplate;
import org.springframework.stereotype.Repository;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Repository
public class Neo4jRepository {
    private final Neo4jTemplate neo4jTemplate;

    public Neo4jRepository(Neo4jTemplate neo4jTemplate) {
        this.neo4jTemplate = neo4jTemplate;
    }

    public List<Long> getFollowerIds(long userId) {
        // Return the list of user IDs who follow the given user
        return neo4jTemplate.findAll(
            "MATCH (:User {user_id: $userId})<-[:FOLLOWS]-(follower:User) RETURN follower.user_id AS id",
            Map.of("userId", userId),
            Long.class
        );
    }
}
