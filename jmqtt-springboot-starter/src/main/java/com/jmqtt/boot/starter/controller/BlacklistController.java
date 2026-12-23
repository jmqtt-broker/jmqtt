package com.jmqtt.boot.starter.controller;

import com.jmqtt.boot.starter.exception.JmqttWebException;
import com.jmqtt.boot.starter.pojo.vo.BlacklistEntryForm;
import com.jmqtt.boot.starter.pojo.vo.BlacklistEntryVO;
import com.jmqtt.boot.starter.pojo.vo.PageResult;
import com.jmqtt.boot.starter.session.CurrentUser;
import com.jmqtt.boot.starter.session.JConst;
import com.jmqtt.core.cluster.BlacklistEntry;
import com.jmqtt.core.cluster.ClusterBlacklistStore;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.List;

/** 黑名单管理：查询对所有登录用户开放，写操作仅超级用户 */
@RestController
@RequiredArgsConstructor
@RequestMapping(JConst.contextPath + "/blacklist")
public class BlacklistController {

    @GetMapping
    public PageResult<BlacklistEntryVO> list(
            @RequestParam(name = "page", defaultValue = "1") int page,
            @RequestParam(name = "pageSize", defaultValue = "10") int pageSize,
            @RequestParam(name = "keyword", required = false) String keyword,
            @RequestParam(name = "type", required = false) String type,
            @RequestParam(name = "status", required = false) String status) {
        ClusterBlacklistStore.PageSlice slice = ClusterBlacklistStore.findPage(page, pageSize, keyword, type, status);
        List<BlacklistEntryVO> items = new ArrayList<>(slice.getItems().size());
        for (BlacklistEntry entry : slice.getItems()) {
            items.add(BlacklistEntryVO.of(entry));
        }
        return PageResult.of(items, slice.getTotal(), slice.getPage(), slice.getPageSize());
    }

    @PostMapping
    public BlacklistEntryVO create(@RequestBody BlacklistEntryForm form) {
        requireSuperuser();
        BlacklistEntry saved = save(form, true, null);
        return BlacklistEntryVO.of(saved);
    }

    @PutMapping("/{id}")
    public BlacklistEntryVO update(@PathVariable("id") String id, @RequestBody BlacklistEntryForm form) {
        requireSuperuser();
        BlacklistEntry saved = save(form, false, id);
        return BlacklistEntryVO.of(saved);
    }

    @DeleteMapping("/{id}")
    public void delete(@PathVariable("id") String id) {
        requireSuperuser();
        if (!ClusterBlacklistStore.deleteEntry(id)) {
            throw new JmqttWebException("规则不存在或删除失败");
        }
    }

    @PatchMapping("/{id}/enabled")
    public BlacklistEntryVO setEnabled(@PathVariable("id") String id, @RequestBody BlacklistEntryForm form) {
        requireSuperuser();
        if (form == null || form.getEnabled() == null) {
            throw new JmqttWebException("enabled 不能为空");
        }
        BlacklistEntry updated = ClusterBlacklistStore.setEnabled(id, form.getEnabled(), CurrentUser.getUsername());
        if (updated == null) {
            throw new JmqttWebException("规则不存在");
        }
        return BlacklistEntryVO.of(updated);
    }

    private BlacklistEntry save(BlacklistEntryForm form, boolean create, String id) {
        if (form == null) {
            throw new JmqttWebException("请求体不能为空");
        }
        BlacklistEntry entry = new BlacklistEntry();
        entry.setId(id);
        entry.setType(form.getType());
        entry.setValue(form.getValue());
        entry.setEnabled(form.getEnabled() == null || form.getEnabled());
        entry.setExpireAt(form.getExpireAt() == null ? 0L : form.getExpireAt());
        entry.setReason(form.getReason());
        try {
            BlacklistEntry saved = ClusterBlacklistStore.saveEntry(entry, create, CurrentUser.getUsername());
            if (saved == null) {
                throw new JmqttWebException("规则不存在");
            }
            return saved;
        } catch (IllegalArgumentException | IllegalStateException e) {
            throw new JmqttWebException(e.getMessage());
        }
    }

    private void requireSuperuser() {
        if (!CurrentUser.isSuperuser()) {
            throw new JmqttWebException("仅超级用户可管理黑名单");
        }
    }
}
