package com.jmqtt.boot.starter.controller;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.boot.starter.exception.JmqttWebException;
import com.jmqtt.boot.starter.pojo.vo.PageResult;
import com.jmqtt.boot.starter.pojo.vo.UserCreateForm;
import com.jmqtt.boot.starter.pojo.vo.UserUpdateForm;
import com.jmqtt.boot.starter.pojo.vo.UserVO;
import com.jmqtt.boot.starter.session.CurrentUser;
import com.jmqtt.boot.starter.session.JConst;
import com.jmqtt.core.cluster.ClusterUserStore;
import com.jmqtt.core.mqtt.JmqttContext;
import com.jmqtt.core.mqtt.config.BrokerConfig;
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

/** 用户管理：非 ACL 部分，存储基于 ClusterUserStore.userCache */
@RestController
@RequiredArgsConstructor
@RequestMapping(JConst.contextPath + "/users")
public class UserController {

    private static final int DEFAULT_PAGE_SIZE = 10;
    private static final int MAX_PAGE_SIZE = 100;

    @GetMapping
    public PageResult<UserVO> list(
            @RequestParam(name = "page", defaultValue = "1") int page,
            @RequestParam(name = "pageSize", defaultValue = "10") int pageSize,
            @RequestParam(name = "keyword", required = false) String keyword) {
        // 列表查询对所有已登录用户开放（含非超管），仅写操作要求超管
        int safePage = Math.max(page, 1);
        int safePageSize = pageSize <= 0 ? DEFAULT_PAGE_SIZE : Math.min(pageSize, MAX_PAGE_SIZE);
        ClusterUserStore.PageSlice slice = ClusterUserStore.findPage(safePage, safePageSize, keyword);
        List<UserVO> result = new ArrayList<>(slice.getItems().size());
        for (ClusterUserStore.UserCredentials cred : slice.getItems()) {
            result.add(toVO(cred));
        }
        return PageResult.of(result, slice.getTotal(), safePage, safePageSize);
    }

    @PostMapping
    public UserVO create(@RequestBody UserCreateForm form) {
        requireSuperuser();
        if (form == null || StrUtil.isBlank(form.getUsername())) {
            throw new JmqttWebException("用户名不能为空");
        }
        if (StrUtil.isBlank(form.getPassword())) {
            throw new JmqttWebException("密码不能为空");
        }
        String username = form.getUsername().trim();
        if (isBuiltinUser(username)) {
            throw new JmqttWebException("内置管理员账户不可通过此接口创建");
        }
        if (ClusterUserStore.get(username) != null) {
            throw new JmqttWebException("用户名已存在");
        }
        boolean ok = ClusterUserStore.createUser(username, form.getPassword(), form.getRemark(), form.isSuperuser());
        if (!ok) {
            throw new JmqttWebException("创建用户失败");
        }
        return toVO(ClusterUserStore.get(username));
    }

    @PutMapping("/{username}")
    public UserVO update(@PathVariable("username") String username, @RequestBody UserUpdateForm form) {
        requireSuperuser();
        if (form == null) {
            throw new JmqttWebException("请求体不能为空");
        }
        if (isBuiltinUser(username)) {
            throw new JmqttWebException("内置管理员账户不可编辑");
        }
        ClusterUserStore.UserCredentials existing = ClusterUserStore.get(username);
        if (existing == null) {
            throw new JmqttWebException("用户不存在");
        }
        if (StrUtil.isNotBlank(form.getPassword())) {
            ClusterUserStore.updatePassword(username, form.getPassword());
        }
        if (form.getSuperuser() != null) {
            ClusterUserStore.setSuperuser(username, form.getSuperuser());
        }
        if (form.getEnabled() != null) {
            if (!form.getEnabled() && isSelf(username)) {
                throw new JmqttWebException("不能禁用当前登录账户");
            }
            ClusterUserStore.setEnabled(username, form.getEnabled());
        }
        if (form.getRemark() != null) {
            ClusterUserStore.updateRemark(username, form.getRemark());
        }
        return toVO(ClusterUserStore.get(username));
    }

    @DeleteMapping("/{username}")
    public void delete(@PathVariable("username") String username) {
        requireSuperuser();
        if (isBuiltinUser(username)) {
            throw new JmqttWebException("内置管理员账户不可删除");
        }
        if (!ClusterUserStore.deleteUser(username)) {
            throw new JmqttWebException("用户不存在或删除失败");
        }
    }

    /** 启用/禁用用户：禁用后无法登录控制台，也无法通过 MQTT 认证 */
    @PatchMapping("/{username}/enabled")
    public UserVO setEnabled(@PathVariable("username") String username, @RequestBody UserUpdateForm form) {
        requireSuperuser();
        if (form == null || form.getEnabled() == null) {
            throw new JmqttWebException("enabled 不能为空");
        }
        if (isBuiltinUser(username)) {
            throw new JmqttWebException("内置管理员账户不可禁用");
        }
        if (!form.getEnabled() && isSelf(username)) {
            throw new JmqttWebException("不能禁用当前登录账户");
        }
        ClusterUserStore.UserCredentials existing = ClusterUserStore.get(username);
        if (existing == null) {
            throw new JmqttWebException("用户不存在");
        }
        if (existing.isEnabled() != form.getEnabled()) {
            if (!ClusterUserStore.setEnabled(username, form.getEnabled())) {
                throw new JmqttWebException("更新用户状态失败");
            }
        }
        return toVO(ClusterUserStore.get(username));
    }

    private boolean isSelf(String username) {
        return username != null && username.equals(CurrentUser.getUsername());
    }

    private void requireSuperuser() {
        if (!CurrentUser.isSuperuser()) {
            throw new JmqttWebException("仅超级用户可管理用户");
        }
    }

    /** yml 中配置的默认账户，始终为超管且完全只读 */
    private boolean isBuiltinUser(String username) {
        BrokerConfig broker = JmqttContext.getJmqttConfig().getBroker();
        String builtin = broker == null ? null : broker.getUser();
        return builtin != null && builtin.equals(username);
    }

    private UserVO toVO(ClusterUserStore.UserCredentials cred) {
        UserVO vo = new UserVO();
        vo.setUsername(cred.getUsername());
        vo.setEnabled(cred.isEnabled());
        vo.setSuperuser(cred.isSuperuser());
        vo.setBuiltin(isBuiltinUser(cred.getUsername()));
        vo.setRemark(cred.getRemark());
        vo.setCreateTime(cred.getCreateTime());
        vo.setUpdateTime(cred.getUpdateTime());
        return vo;
    }
}
