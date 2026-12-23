package com.jmqtt.boot.starter.controller;

import com.jmqtt.boot.starter.exception.JmqttWebException;
import com.jmqtt.boot.starter.pojo.vo.AclRuleForm;
import com.jmqtt.boot.starter.pojo.vo.AclRuleVO;
import com.jmqtt.boot.starter.pojo.vo.PageResult;
import com.jmqtt.boot.starter.session.CurrentUser;
import com.jmqtt.boot.starter.session.JConst;
import com.jmqtt.core.cluster.AclRule;
import com.jmqtt.core.cluster.ClusterAclStore;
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

/** ACL 权限规则管理：查询对所有登录用户开放，写操作仅超级用户 */
@RestController
@RequiredArgsConstructor
@RequestMapping(JConst.contextPath + "/acl-rules")
public class AclController {

    @GetMapping
    public PageResult<AclRuleVO> list(
            @RequestParam(name = "page", defaultValue = "1") int page,
            @RequestParam(name = "pageSize", defaultValue = "10") int pageSize,
            @RequestParam(name = "keyword", required = false) String keyword,
            @RequestParam(name = "principalType", required = false) String principalType,
            @RequestParam(name = "action", required = false) String action) {
        ClusterAclStore.PageSlice slice = ClusterAclStore.findPage(page, pageSize, keyword, principalType, action);
        List<AclRuleVO> items = new ArrayList<>(slice.getItems().size());
        for (AclRule rule : slice.getItems()) {
            items.add(AclRuleVO.of(rule));
        }
        return PageResult.of(items, slice.getTotal(), slice.getPage(), slice.getPageSize());
    }

    @PostMapping
    public AclRuleVO create(@RequestBody AclRuleForm form) {
        requireSuperuser();
        AclRule saved = save(form, true, null);
        return AclRuleVO.of(saved);
    }

    @PutMapping("/{id}")
    public AclRuleVO update(@PathVariable("id") String id, @RequestBody AclRuleForm form) {
        requireSuperuser();
        AclRule saved = save(form, false, id);
        return AclRuleVO.of(saved);
    }

    @DeleteMapping("/{id}")
    public void delete(@PathVariable("id") String id) {
        requireSuperuser();
        if (!ClusterAclStore.deleteRule(id)) {
            throw new JmqttWebException("规则不存在或删除失败");
        }
    }

    @PatchMapping("/{id}/enabled")
    public AclRuleVO setEnabled(@PathVariable("id") String id, @RequestBody AclRuleForm form) {
        requireSuperuser();
        if (form == null || form.getEnabled() == null) {
            throw new JmqttWebException("enabled 不能为空");
        }
        AclRule updated = ClusterAclStore.setEnabled(id, form.getEnabled());
        if (updated == null) {
            throw new JmqttWebException("规则不存在");
        }
        return AclRuleVO.of(updated);
    }

    private AclRule save(AclRuleForm form, boolean create, String id) {
        if (form == null) {
            throw new JmqttWebException("请求体不能为空");
        }
        AclRule rule = new AclRule();
        rule.setId(id);
        rule.setPrincipalType(form.getPrincipalType());
        rule.setPrincipal(form.getPrincipal());
        rule.setAction(form.getAction());
        rule.setTopicFilter(form.getTopicFilter());
        rule.setEffect(form.getEffect());
        rule.setPriority(form.getPriority());
        rule.setEnabled(form.getEnabled() == null || form.getEnabled());
        rule.setRemark(form.getRemark());
        try {
            AclRule saved = ClusterAclStore.saveRule(rule, create);
            if (saved == null) {
                throw new JmqttWebException("规则不存在");
            }
            return saved;
        } catch (IllegalArgumentException e) {
            throw new JmqttWebException(e.getMessage());
        } catch (IllegalStateException e) {
            throw new JmqttWebException(e.getMessage());
        }
    }

    private void requireSuperuser() {
        if (!CurrentUser.isSuperuser()) {
            throw new JmqttWebException("仅超级用户可管理 ACL 规则");
        }
    }
}
