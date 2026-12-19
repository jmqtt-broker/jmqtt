package com.jmqtt.boot.starter.pojo.vo;

import lombok.Getter;
import lombok.Setter;

import java.util.List;

/** 通用分页响应结构：list 为当前页数据，total 为过滤后的总条数 */
@Getter
@Setter
public class PageResult<T> {

    private List<T> list;

    private long total;

    /** 当前页码，从 1 开始 */
    private int page;

    private int pageSize;

    private long totalPages;

    public static <T> PageResult<T> of(List<T> list, long total, int page, int pageSize) {
        PageResult<T> result = new PageResult<>();
        result.setList(list);
        result.setTotal(total);
        result.setPage(page);
        result.setPageSize(pageSize);
        result.setTotalPages(pageSize <= 0 ? 0 : (total + pageSize - 1) / pageSize);
        return result;
    }
}
