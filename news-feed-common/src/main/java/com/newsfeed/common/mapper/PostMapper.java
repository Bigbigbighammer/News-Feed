package com.newsfeed.common.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.newsfeed.common.entity.Post;
import org.apache.ibatis.annotations.Mapper;

@Mapper
public interface PostMapper extends BaseMapper<Post> {
}
