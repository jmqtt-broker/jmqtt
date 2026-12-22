package com.jmqtt.core.mqtt.subscribe;

import com.jmqtt.core.common.JmqttConst;
import com.jmqtt.core.mqtt.model.Subscription;
import lombok.extern.slf4j.Slf4j;

import java.lang.ref.WeakReference;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentHashMap.KeySetView;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Slf4j
public class DefaultSubscriptionTreeMatcher implements SubscriptionMatcher {

    private static final String GROUP_STR = JmqttConst.SHARE_IDENTIFIERS;
    private static final Pattern SHARE_PATTERN = Pattern.compile("(\\" + GROUP_STR + ")(/\\w+)/(\\S+)");

    private final TreeNode root = new TreeNode(Token.intern("root"));

    private static final Token EMPTY = Token.intern("");
    private static final Token SINGLE = Token.intern(JmqttConst.WILDCARD_SINGLE);
    private static final Token MULTY = Token.intern(JmqttConst.WILDCARD_MULTY);
    private static final Token GROUP = Token.intern(GROUP_STR);

    private String sharedSubscriptionStrategy = "random";

    public DefaultSubscriptionTreeMatcher() {
    }

    @Override
    public boolean subscribe(Subscription subscription) {
        try {
            String topic = subscription.getTopic();
            String[] tokens = topic.split("/");
            TreeNode currentNode = getTreeNode(tokens, 0, root);
            KeySetView<Subscription, Boolean> subscribers = currentNode.getSubscribers();
            if (subscription.getSubRes() == null) {
                subscription.setSubRes(true);
            }
            boolean added = subscribers.add(subscription);
            if (!added) {
                Subscription existing = findExisting(subscribers, subscription);
                if (existing != null) {
                    if (existing.getQos() != subscription.getQos()) {
                        existing.setQos(subscription.getQos());
                    }
                    if (subscription.getSubRes() != null) {
                        existing.setSubRes(subscription.getSubRes());
                    }
                }
            }
            return added;
        } catch (Exception ex) {
            log.warn("[Subscription] -> Subscribe failed,clientId={},topic={},qos={}",
                    subscription.getClientId(), subscription.getTopic(), subscription.getQos());
            return false;
        }
    }

    private Subscription findExisting(KeySetView<Subscription, Boolean> subscribers, Subscription target) {
        for (Subscription sub : subscribers) {
            if (sub.equals(target)) {
                return sub;
            }
        }
        return null;
    }

    @Override
    public boolean unSubscribe(String topic, String clientId) {
        String[] tokens = topic.split("/");
        TreeNode currentNode = getTreeNode(tokens, 0, root);
        return currentNode.getSubscribers().remove(new Subscription(clientId, topic, 1));
    }

    private TreeNode getTreeNode(String[] tokens, int depth, TreeNode node) {
        Token token = Token.intern(tokens[depth]);
        TreeNode matchNode = node.children.computeIfAbsent(token, TreeNode::new);
        if (depth + 1 < tokens.length) {
            return getTreeNode(tokens, depth + 1, matchNode);
        } else {
            return matchNode;
        }
    }

    @Override
    public Set<Subscription> match(String topic, String clientId) {
        Set<Subscription> subscriptions = new HashSet<>();
        String[] tokens = topic.split("/");
        matchOnNode(tokens, 0, root, subscriptions);
        return filterSharedSub(subscriptions, null, clientId);
    }

    @Override
    public Set<Subscription> shareSubscription(String topic, String clientId) {
        Set<Subscription> subscriptions = new HashSet<>();
        Set<Subscription> shareSubscriptions = new HashSet<>();
        String[] tokens = topic.split("/");
        matchOnNode(tokens, 0, root, subscriptions);
        filterSharedSub(subscriptions, shareSubscriptions, clientId);
        return shareSubscriptions;
    }

    private void matchOnNode(String[] tokens, int depth, TreeNode node,
                             Set<Subscription> subscriptions) {
        if (depth >= tokens.length) {
            return;
        }
        Token token = Token.intern(tokens[depth]);
        boolean last = (depth + 1 == tokens.length);

        if (last) {
            TreeNode exact = node.children.get(token);
            if (exact != null) {
                subscriptions.addAll(exact.subscribers);
            }
            TreeNode single = node.children.get(SINGLE);
            if (single != null) {
                subscriptions.addAll(single.subscribers);
            }
            TreeNode multi = node.children.get(MULTY);
            if (multi != null) {
                subscriptions.addAll(multi.subscribers);
            }
            TreeNode group = node.children.get(GROUP);
            if (group != null) {
                matchShareGroup(tokens, depth, group, true, subscriptions);
            }
        } else {
            TreeNode exact = node.children.get(token);
            if (exact != null) {
                matchOnNode(tokens, depth + 1, exact, subscriptions);
            }
            TreeNode single = node.children.get(SINGLE);
            if (single != null) {
                matchOnNode(tokens, depth + 1, single, subscriptions);
            }
            TreeNode group = node.children.get(GROUP);
            if (group != null) {
                matchShareGroup(tokens, depth, group, false, subscriptions);
            }
            TreeNode multi = node.children.get(MULTY);
            if (multi != null) {
                subscriptions.addAll(multi.subscribers);
            }
        }
    }

    private void matchShareGroup(String[] tokens, int depth, TreeNode group, boolean last,
                                 Set<Subscription> subscriptions) {
        Token token = Token.intern(tokens[depth]);
        for (TreeNode groupNode : group.children.values()) {
            for (TreeNode inner : groupNode.children.values()) {
                if (inner.token.equals(MULTY)) {
                    subscriptions.addAll(inner.subscribers);
                } else if (inner.token.equals(SINGLE) || inner.token.equals(token)) {
                    if (last) {
                        subscriptions.addAll(inner.subscribers);
                    } else {
                        matchOnNode(tokens, depth + 1, inner, subscriptions);
                    }
                }
            }
            if (last) {
                subscriptions.addAll(groupNode.subscribers);
            }
        }
        if (last) {
            subscriptions.addAll(group.subscribers);
        }
    }

    private Set<Subscription> filterSharedSub(Set<Subscription> subscriptions, Set<Subscription> shareSubscriptions, String clientId) {
        boolean hasGroup = false;
        for (Subscription sub : subscriptions) {
            if (sub.getTopic().startsWith(GROUP_STR)) {
                hasGroup = true;
                break;
            }
        }
        if (!hasGroup) {
            return subscriptions;
        }

        Map<String, Set<Subscription>> groupSharedSubs = new HashMap<>();
        Set<Subscription> filteredSubs = new HashSet<>();
        for (Subscription sub : subscriptions) {
            String topic = sub.getTopic();
            if (topic.startsWith(GROUP_STR)) {
                Set<Subscription> subs = groupSharedSubs.computeIfAbsent(topic, k -> new HashSet<>());
                subs.add(sub);
            } else {
                filteredSubs.add(sub);
            }
        }
        Collection<Set<Subscription>> groups = groupSharedSubs.values();
        for (Set<Subscription> group : groups) {
            Subscription sub = selectOneByStrategy(group, clientId, sharedSubscriptionStrategy);
            if (sub != null) {
                filteredSubs.add(sub);
                if (shareSubscriptions != null) {
                    shareSubscriptions.add(sub);
                }
            }
        }
        return filteredSubs;
    }

    private Subscription selectOneByStrategy(Set<Subscription> group, String clientId, String strategy) {
        if ("random".equals(strategy)) {
            int size = group.size();
            if (size == 0) {
                return null;
            }
            int target = ThreadLocalRandom.current().nextInt(size);
            int i = 0;
            for (Subscription sub : group) {
                if (i == target) {
                    return sub;
                }
                i++;
            }
            return null;
        } else {
            Iterator<Subscription> it = group.iterator();
            return it.hasNext() ? it.next() : null;
        }
    }

    @Override
    public boolean isMatch(String pubTopic, String subTopic) {
        if (pubTopic.equals(subTopic)) {
            return true;
        }
        String realSubTopic = subTopic;
        if (subTopic.startsWith(GROUP_STR)) {
            Matcher m = SHARE_PATTERN.matcher(subTopic);
            if (m.find()) {
                realSubTopic = m.group(3);
            } else {
                return false;
            }
        }
        return innerIsMatch(pubTopic, realSubTopic);
    }

    private boolean innerIsMatch(String pubTopic, String subTopic) {
        if (pubTopic.equals(subTopic)) {
            return true;
        }
        String[] pubTokens = pubTopic.split("/");
        String[] subTokens = subTopic.split("/");
        int pubLen = pubTokens.length;
        int subLen = subTokens.length;
        if (pubLen != subLen) {
            if (subLen > pubLen || !MULTY.token.equals(subTokens[subLen - 1])) {
                return false;
            }
        }
        for (int i = 0; i < pubLen; i++) {
            String subStr = subTokens[i];
            if (MULTY.token.equals(subStr)) {
                return true;
            }
            if (!SINGLE.token.equals(subStr) && !pubTokens[i].equals(subStr)) {
                return false;
            }
            if (i == subLen - 1) {
                return true;
            }
        }
        return false;
    }

    static class Token {

        final String token;
        final int hash;

        private Token(String token) {
            this.token = token;
            this.hash = token.hashCode();
        }

        private static final ConcurrentHashMap<String, WeakReference<Token>> INTERN_POOL = new ConcurrentHashMap<>();
        private static final AtomicInteger CLEANUP_COUNTER = new AtomicInteger(0);
        private static final int CLEANUP_INTERVAL = 1000;

        public static Token intern(String s) {
            WeakReference<Token> ref = INTERN_POOL.get(s);
            Token t = ref != null ? ref.get() : null;
            if (t != null) {
                return t;
            }
            t = new Token(s);
            INTERN_POOL.put(s, new WeakReference<>(t));
            Thread.startVirtualThread(() -> {
                if (CLEANUP_COUNTER.incrementAndGet() >= CLEANUP_INTERVAL) {
                    CLEANUP_COUNTER.set(0);
                    INTERN_POOL.entrySet().removeIf(e -> e.getValue().get() == null);
                }
            });
            return t;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            Token other = (Token) o;
            if (this.hash != other.hash) {
                return false;
            }
            return Objects.equals(token, other.token);
        }

        @Override
        public int hashCode() {
            return hash;
        }
    }

    class TreeNode {

        final Token token;

        final ConcurrentHashMap<Token, TreeNode> children = new ConcurrentHashMap<>();

        final KeySetView<Subscription, Boolean> subscribers = ConcurrentHashMap.newKeySet();

        public TreeNode(Token token) {
            this.token = token;
        }

        public KeySetView<Subscription, Boolean> getSubscribers() {
            return subscribers;
        }

        public Token getToken() {
            return token;
        }
    }

    @Override
    public String getPubTopic(String subTopic) {
        if (subTopic.startsWith(GROUP_STR)) {
            Matcher m = SHARE_PATTERN.matcher(subTopic);
            if (m.find()) {
                return m.group(3);
            }
        }
        return subTopic;
    }

    /**
     * 按路径从本地全量订阅树下钻一层，返回子节点只读快照。
     * 纯本地内存遍历，不触发 Ignite 分布式扫描；返回对象与运行时 TreeNode 解耦。
     */
    @Override
    public List<TopicNodeSnapshot> childrenOf(String path) {
        String normalized = normalizePath(path);
        TreeNode current = root;
        if (!normalized.isEmpty()) {
            for (String token : normalized.split("/")) {
                if (token.isEmpty()) {
                    continue;
                }
                current = current.children.get(Token.intern(token));
                if (current == null) {
                    return Collections.emptyList();
                }
            }
        }
        List<TopicNodeSnapshot> result = new ArrayList<>(current.children.size());
        for (Map.Entry<Token, TreeNode> e : current.children.entrySet()) {
            TreeNode child = e.getValue();
            String name = e.getKey().token;
            String childPath = normalized.isEmpty() ? name : normalized + "/" + name;
            TopicNodeSnapshot snap = new TopicNodeSnapshot();
            snap.setName(name);
            snap.setPath(childPath);
            snap.setDirectCount(child.subscribers.size());
            snap.setSubscriberCount(countSubscriptions(child));
            snap.setHasChildren(!child.children.isEmpty());
            snap.setWildcard(JmqttConst.WILDCARD_SINGLE.equals(name)
                    || JmqttConst.WILDCARD_MULTY.equals(name)
                    || childPath.startsWith(GROUP_STR));
            for (Subscription sub : child.subscribers) {
                snap.getSubscriptions().add(copyOf(sub));
            }
            result.add(snap);
        }
        result.sort(Comparator.comparing(TopicNodeSnapshot::getPath, Comparator.nullsLast(String::compareTo)));
        return result;
    }

    private String normalizePath(String path) {
        if (path == null) {
            return "";
        }
        String s = path.trim();
        while (s.startsWith("/")) {
            s = s.substring(1);
        }
        while (s.endsWith("/")) {
            s = s.substring(0, s.length() - 1);
        }
        return s;
    }

    /** 迭代统计以 node 为根的子树订阅总数，避免深层级递归栈溢出 */
    private int countSubscriptions(TreeNode node) {
        int count = 0;
        Deque<TreeNode> stack = new ArrayDeque<>();
        stack.push(node);
        while (!stack.isEmpty()) {
            TreeNode cur = stack.pop();
            count += cur.subscribers.size();
            for (TreeNode child : cur.children.values()) {
                stack.push(child);
            }
        }
        return count;
    }

    /** 字段级拷贝，避免暴露 matcher 内部持有的 Subscription 对象 */
    private Subscription copyOf(Subscription src) {
        Subscription copy = new Subscription();
        copy.setBrokerId(src.getBrokerId());
        copy.setClientId(src.getClientId());
        copy.setTopic(src.getTopic());
        copy.setQos(src.getQos());
        copy.setSubRes(src.getSubRes());
        if (src.getOption() != null) {
            com.jmqtt.core.mqtt.model.SubscriptionOption opt = new com.jmqtt.core.mqtt.model.SubscriptionOption();
            opt.setNoLocal(src.getOption().getNoLocal());
            opt.setRetainAsPublished(src.getOption().getRetainAsPublished());
            opt.setRetainHandling(src.getOption().getRetainHandling());
            opt.setSubscriptionIdentifier(src.getOption().getSubscriptionIdentifier());
            copy.setOption(opt);
        }
        if (src.getProperty() != null) {
            copy.setProperty(new HashMap<>(src.getProperty()));
        }
        return copy;
    }
}
