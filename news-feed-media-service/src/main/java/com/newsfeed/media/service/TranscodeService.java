package com.newsfeed.media.service;

import org.springframework.stereotype.Service;
import java.util.List;

@Service
public class TranscodeService {
    public List<String> process(List<String> mediaKeys) {
        return mediaKeys.stream().map(key -> "https://cdn.example.com/processed/" + key).toList();
    }
}
