package com.jmqtt.boot.starter.controller;

import cn.hutool.core.util.StrUtil;
import com.jmqtt.boot.starter.bridge.BridgeManager;
import com.jmqtt.boot.starter.bridge.TopicExpressionResolver;
import com.jmqtt.boot.starter.bridge.model.BridgeDefinition;
import com.jmqtt.boot.starter.bridge.model.BridgeMetrics;
import com.jmqtt.boot.starter.bridge.model.BridgeRule;
import com.jmqtt.boot.starter.bridge.store.BridgeStore;
import com.jmqtt.boot.starter.exception.JmqttWebException;
import com.jmqtt.boot.starter.pojo.vo.BridgeForm;
import com.jmqtt.boot.starter.pojo.vo.BridgeRuleForm;
import com.jmqtt.boot.starter.pojo.vo.BridgeRuleVO;
import com.jmqtt.boot.starter.pojo.vo.BridgeVO;
import com.jmqtt.boot.starter.session.CurrentUser;
import com.jmqtt.boot.starter.session.JConst;
import com.jmqtt.core.mqtt.helper.TopicFilterUtil;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 数据桥接管理 API：查询对所有登录用户开放，写操作仅超级用户。
 * 凭证明文回显（与页面显示切换按钮配合），owner 由服务内部决策不接受页面传入。
 */
@RestController
@RequiredArgsConstructor
@RequestMapping(JConst.contextPath + "/bridges")
public class BridgeController {

    private final BridgeManager bridgeManager;

    @GetMapping("/capabilities")
    public Map<String, Object> capabilities() {
        return BridgeManager.capabilities();
    }

    @GetMapping
    public List<BridgeVO> list() {
        bridgeManager.syncRuntimes();
        List<BridgeVO> result = new ArrayList<>();
        for (BridgeDefinition def : BridgeStore.allDefinitions()) {
            result.add(toVO(def));
        }
        return result;
    }

    @GetMapping("/{id}")
    public BridgeVO detail(@PathVariable("id") String id) {
        BridgeDefinition def = BridgeStore.getDefinition(id);
        if (def == null) {
            throw new JmqttWebException("桥接器不存在");
        }
        return toVO(def);
    }

    @GetMapping("/{id}/metrics")
    public Map<String, Object> metrics(@PathVariable("id") String id) {
        BridgeDefinition def = BridgeStore.getDefinition(id);
        if (def == null) {
            throw new JmqttWebException("桥接器不存在");
        }
        BridgeMetrics m = bridgeManager.metricsOf(id);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("status", m.getStatus());
        out.put("lastError", m.getLastError());
        out.put("lastConnectedAt", m.getLastConnectedAt());
        out.put("success", m.getSuccess().get());
        out.put("failed", m.getFailed().get());
        out.put("retried", m.getRetried().get());
        out.put("dropped", m.getDropped().get());
        out.put("ownerBrokerId", def.getOwnerBrokerId());
        return out;
    }

    @PostMapping
    public BridgeVO create(@RequestBody BridgeForm form) {
        requireSuperuser();
        validateForm(form, true);
        BridgeDefinition def = new BridgeDefinition();
        applyForm(def, form);
        BridgeDefinition saved = BridgeStore.saveDefinition(def, true);
        bridgeManager.electOwners();
        bridgeManager.syncRuntimes();
        return toVO(saved);
    }

    @PutMapping("/{id}")
    public BridgeVO update(@PathVariable("id") String id, @RequestBody BridgeForm form) {
        requireSuperuser();
        BridgeDefinition existing = BridgeStore.getDefinition(id);
        if (existing == null) {
            throw new JmqttWebException("桥接器不存在");
        }
        validateForm(form, false);
        applyForm(existing, form);
        BridgeDefinition saved = BridgeStore.saveDefinition(existing, false);
        bridgeManager.syncRuntimes();
        return toVO(saved);
    }

    @PatchMapping("/{id}/enabled")
    public BridgeVO setEnabled(@PathVariable("id") String id, @RequestBody BridgeForm form) {
        requireSuperuser();
        if (form == null || form.getEnabled() == null) {
            throw new JmqttWebException("enabled 不能为空");
        }
        BridgeDefinition def = BridgeStore.setEnabled(id, form.getEnabled());
        if (def == null) {
            throw new JmqttWebException("桥接器不存在");
        }
        bridgeManager.syncRuntimes();
        return toVO(def);
    }

    @DeleteMapping("/{id}")
    public void delete(@PathVariable("id") String id) {
        requireSuperuser();
        if (!BridgeStore.deleteDefinition(id)) {
            throw new JmqttWebException("桥接器不存在");
        }
        bridgeManager.syncRuntimes();
    }

    @PostMapping("/{id}/test")
    public Map<String, Object> test(@PathVariable("id") String id) {
        requireSuperuser();
        BridgeDefinition def = BridgeStore.getDefinition(id);
        if (def == null) {
            throw new JmqttWebException("桥接器不存在");
        }
        try {
            bridgeManager.test(def, BridgeStore.rulesOf(id));
            return Map.of("success", true, "message", "连接测试通过");
        } catch (Exception e) {
            return Map.of("success", false, "message", e.getMessage() == null ? e.toString() : e.getMessage());
        }
    }

    @GetMapping("/{id}/rules")
    public List<BridgeRuleVO> rules(@PathVariable("id") String id) {
        if (BridgeStore.getDefinition(id) == null) {
            throw new JmqttWebException("桥接器不存在");
        }
        return toRuleVOs(BridgeStore.rulesOf(id));
    }

    @PostMapping("/{id}/rules")
    public BridgeRuleVO addRule(@PathVariable("id") String id, @RequestBody BridgeRuleForm form) {
        requireSuperuser();
        BridgeDefinition def = BridgeStore.getDefinition(id);
        if (def == null) {
            throw new JmqttWebException("桥接器不存在");
        }
        BridgeRule rule = new BridgeRule();
        rule.setBridgeId(id);
        applyRuleForm(rule, form, def.getType());
        BridgeRule saved = BridgeStore.saveRule(rule, true);
        bridgeManager.syncRuntimes();
        return toRuleVO(saved);
    }

    @PutMapping("/{id}/rules/{ruleId}")
    public BridgeRuleVO updateRule(@PathVariable("id") String id, @PathVariable("ruleId") String ruleId,
                                   @RequestBody BridgeRuleForm form) {
        requireSuperuser();
        BridgeDefinition def = BridgeStore.getDefinition(id);
        BridgeRule existing = BridgeStore.getRule(ruleId);
        if (def == null || existing == null || !id.equals(existing.getBridgeId())) {
            throw new JmqttWebException("桥接规则不存在");
        }
        applyRuleForm(existing, form, def.getType());
        BridgeRule saved = BridgeStore.saveRule(existing, false);
        bridgeManager.syncRuntimes();
        return toRuleVO(saved);
    }

    @PatchMapping("/{id}/rules/{ruleId}/enabled")
    public BridgeRuleVO setRuleEnabled(@PathVariable("id") String id, @PathVariable("ruleId") String ruleId,
                                       @RequestBody BridgeRuleForm form) {
        requireSuperuser();
        if (form == null || form.getEnabled() == null) {
            throw new JmqttWebException("enabled 不能为空");
        }
        BridgeRule rule = BridgeStore.getRule(ruleId);
        if (rule == null || !id.equals(rule.getBridgeId())) {
            throw new JmqttWebException("桥接规则不存在");
        }
        BridgeRule saved = BridgeStore.setRuleEnabled(ruleId, form.getEnabled());
        bridgeManager.syncRuntimes();
        return toRuleVO(saved);
    }

    @DeleteMapping("/{id}/rules/{ruleId}")
    public void deleteRule(@PathVariable("id") String id, @PathVariable("ruleId") String ruleId) {
        requireSuperuser();
        BridgeRule rule = BridgeStore.getRule(ruleId);
        if (rule == null || !id.equals(rule.getBridgeId())) {
            throw new JmqttWebException("桥接规则不存在");
        }
        BridgeStore.deleteRule(ruleId);
        bridgeManager.syncRuntimes();
    }

    /** 表达式预览：便于页面配置 Source 目标 Topic 时验证模板结果 */
    @PostMapping("/topic-preview")
    public Map<String, Object> previewTopic(@RequestBody Map<String, Object> body) {
        requireSuperuser();
        if (body == null) {
            throw new JmqttWebException("请求体不能为空");
        }
        String expr = str(body.get("expr"));
        String sourceTopic = str(body.get("sourceTopic"));
        String payload = str(body.get("payload"));
        int qos = body.get("qos") instanceof Number n ? n.intValue() : 0;
        String resolved = TopicExpressionResolver.resolve(expr, sourceTopic, "bridge:preview", "preview",
                qos, payload.getBytes(StandardCharsets.UTF_8));
        return Map.of("resolved", resolved == null ? "" : resolved, "ok", resolved != null);
    }

    private void validateForm(BridgeForm form, boolean create) {
        if (form == null) {
            throw new JmqttWebException("请求体不能为空");
        }
        if (create && StrUtil.isBlank(form.getName())) {
            throw new JmqttWebException("桥接器名称不能为空");
        }
        String type = form.getType();
        if (StrUtil.isBlank(type) || !BridgeManager.TYPE_DIRECTIONS.containsKey(type.toLowerCase())) {
            throw new JmqttWebException("不支持的桥接器类型");
        }
        if (!BridgeManager.isDriverAvailable(type)) {
            throw new JmqttWebException("该类型桥接驱动尚未实现，当前仅支持 Kafka、RabbitMQ、PostgreSQL 与 MySQL");
        }
        Map<String, String> cfg = form.getConfig();
        if (cfg == null) {
            throw new JmqttWebException("连接配置不能为空");
        }
        if ("kafka".equalsIgnoreCase(type)) {
            if (StrUtil.isBlank(cfg.get("bootstrapServers"))) {
                throw new JmqttWebException("bootstrapServers 不能为空");
            }
        } else if ("postgresql".equalsIgnoreCase(type) || "mysql".equalsIgnoreCase(type)) {
            if (StrUtil.isBlank(cfg.get("host")) || StrUtil.isBlank(cfg.get("database"))) {
                throw new JmqttWebException(type.toUpperCase() + " 的 host 与 database 不能为空");
            }
        } else if ("rabbitmq".equalsIgnoreCase(type)) {
            if (StrUtil.isBlank(cfg.get("host"))) {
                throw new JmqttWebException("RabbitMQ 的 host 不能为空");
            }
        }
    }

    private static void applyForm(BridgeDefinition def, BridgeForm form) {
        if (StrUtil.isNotBlank(form.getName())) def.setName(form.getName().trim());
        if (StrUtil.isNotBlank(form.getType())) def.setType(form.getType().trim().toLowerCase());
        if (form.getEnabled() != null) def.setEnabled(form.getEnabled());
        if (form.getConfig() != null) def.setConfig(new LinkedHashMap<>(form.getConfig()));
    }

    private static void applyRuleForm(BridgeRule rule, BridgeRuleForm form, String bridgeType) {
        if (form == null) {
            throw new JmqttWebException("请求体不能为空");
        }
        String direction = form.getDirection() == null ? null : form.getDirection().trim().toUpperCase();
        if (StrUtil.isBlank(direction)) {
            throw new JmqttWebException("规则方向不能为空");
        }
        if (!BridgeManager.isDirectionSupported(bridgeType, direction)) {
            throw new JmqttWebException("类型 " + bridgeType.toUpperCase() + " 不支持方向 " + direction);
        }
        rule.setDirection(direction);
        if (form.getEnabled() != null) rule.setEnabled(form.getEnabled());
        if (form.getTopicFilter() != null) rule.setTopicFilter(form.getTopicFilter().trim());
        if (form.getTargetTopic() != null) rule.setTargetTopic(form.getTargetTopic().trim());
        if (form.getSqlTemplate() != null) rule.setSqlTemplate(form.getSqlTemplate().trim());
        if (form.getTargetTopicExpr() != null) rule.setTargetTopicExpr(form.getTargetTopicExpr().trim());
        if (form.getDefaultTargetTopic() != null) rule.setDefaultTargetTopic(form.getDefaultTargetTopic().trim());
        if (form.getQos() != null) rule.setQos(form.getQos());
        if (form.getRetain() != null) rule.setRetain(form.getRetain());

        if (StrUtil.isBlank(rule.getTopicFilter())) {
            throw new JmqttWebException("topicFilter 不能为空");
        }
        if (BridgeRule.DIRECTION_SINK.equals(direction)) {
            if (!TopicFilterUtil.isValidFilter(rule.getTopicFilter())) {
                throw new JmqttWebException("topicFilter 不是合法的 MQTT 主题过滤器");
            }
            if (StrUtil.isBlank(rule.getTargetTopic())) {
                throw new JmqttWebException("目标 topic / 表名不能为空");
            }
        } else if (BridgeRule.DIRECTION_SOURCE.equals(direction)) {
            if (StrUtil.isBlank(rule.getTargetTopicExpr()) && StrUtil.isBlank(rule.getDefaultTargetTopic())) {
                throw new JmqttWebException("SOURCE 规则需配置目标 topic 表达式或默认 topic");
            }
            if (rule.getQos() < 0 || rule.getQos() > 2) {
                throw new JmqttWebException("QoS 仅支持 0/1/2");
            }
        }
    }

    private BridgeVO toVO(BridgeDefinition def) {
        BridgeVO vo = new BridgeVO();
        vo.setId(def.getId());
        vo.setName(def.getName());
        vo.setType(def.getType());
        vo.setEnabled(def.isEnabled());
        vo.setConfig(def.getConfig());
        vo.setOwnerBrokerId(def.getOwnerBrokerId());
        vo.setImplemented(BridgeManager.isDriverAvailable(def.getType()));
        vo.setCreatedAt(def.getCreatedAt());
        vo.setUpdatedAt(def.getUpdatedAt());
        BridgeMetrics m = bridgeManager.metricsOf(def.getId());
        vo.setStatus(m.getStatus());
        vo.setLastError(m.getLastError());
        vo.setLastConnectedAt(m.getLastConnectedAt());
        vo.setSuccess(m.getSuccess().get());
        vo.setFailed(m.getFailed().get());
        vo.setRetried(m.getRetried().get());
        vo.setDropped(m.getDropped().get());
        vo.setRules(toRuleVOs(BridgeStore.rulesOf(def.getId())));
        return vo;
    }

    private static List<BridgeRuleVO> toRuleVOs(List<BridgeRule> rules) {
        List<BridgeRuleVO> out = new ArrayList<>(rules.size());
        for (BridgeRule r : rules) {
            BridgeRuleVO v = new BridgeRuleVO();
            v.setId(r.getId());
            v.setBridgeId(r.getBridgeId());
            v.setDirection(r.getDirection());
            v.setEnabled(r.isEnabled());
            v.setTopicFilter(r.getTopicFilter());
            v.setTargetTopic(r.getTargetTopic());
            v.setSqlTemplate(r.getSqlTemplate());
            v.setTargetTopicExpr(r.getTargetTopicExpr());
            v.setDefaultTargetTopic(r.getDefaultTargetTopic());
            v.setQos(r.getQos());
            v.setRetain(r.isRetain());
            v.setCreatedAt(r.getCreatedAt());
            v.setUpdatedAt(r.getUpdatedAt());
            out.add(v);
        }
        return out;
    }

    private static BridgeRuleVO toRuleVO(BridgeRule r) {
        return toRuleVOs(List.of(r)).get(0);
    }

    private static String str(Object o) {
        return o == null ? "" : String.valueOf(o);
    }

    private void requireSuperuser() {
        if (!CurrentUser.isSuperuser()) {
            throw new JmqttWebException("仅超级用户可管理数据桥接");
        }
    }
}
