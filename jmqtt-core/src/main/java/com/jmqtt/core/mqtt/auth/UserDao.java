package com.jmqtt.core.mqtt.auth;

import cn.hutool.core.util.IdUtil;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.jmqtt.core.mqtt.auth.scram.ScramMechanism;
import com.jmqtt.core.mqtt.auth.scram.ScramServer;
import com.jmqtt.core.mqtt.store.persist.DB;
import com.jmqtt.core.mqtt.store.persist.mapper.UserMapper;
import com.jmqtt.core.mqtt.store.persist.po.UserDO;
import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.List;

@Slf4j
public class UserDao {

    public static final int DEFAULT_SALT_LEN = 16;
    public static final int DEFAULT_ITERATIONS = 4096;

    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    public static byte[] newSalt() {
        byte[] salt = new byte[DEFAULT_SALT_LEN];
        SECURE_RANDOM.nextBytes(salt);
        return salt;
    }

    public static byte[] computeSaltedPassword(ScramMechanism mechanism, String password, byte[] salt, int iterations) {
        return ScramServer.computeSaltedPassword(mechanism, password.getBytes(StandardCharsets.UTF_8), salt, iterations);
    }

    public static boolean verifyPasswordRaw(String rawPassword, byte[] salt, int iterations, byte[] expectedSha256) {
        if (rawPassword == null || salt == null || expectedSha256 == null) {
            return false;
        }
        byte[] computed = computeSaltedPassword(ScramMechanism.SCRAM_SHA_256, rawPassword, salt, iterations);
        return constantTimeEquals(expectedSha256, computed);
    }

    private static boolean constantTimeEquals(byte[] a, byte[] b) {
        if (a.length != b.length) return false;
        int diff = 0;
        for (int i = 0; i < a.length; i++) {
            diff |= a[i] ^ b[i];
        }
        return diff == 0;
    }

    public static UserDO findByUsername(String username) {
        if (username == null) return null;
        return DB.getInstance().execute(UserMapper.class, m -> m.selectOne(
                Wrappers.lambdaQuery(UserDO.class).eq(UserDO::getUsername, username)));
    }

    public static List<UserDO> findBatch(long lastId, int limit) {
        return DB.getInstance().execute(UserMapper.class,
                m -> m.selectList(Wrappers.lambdaQuery(UserDO.class)
                        .gt(UserDO::getId, lastId)
                        .orderByAsc(UserDO::getId)
                        .last("LIMIT " + limit)));
    }

    public static UserDO createUser(String username, String password, String remark) {
        byte[] salt = newSalt();
        byte[] pwBytes = password.getBytes(StandardCharsets.UTF_8);
        byte[] sha1 = ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_1, pwBytes, salt, DEFAULT_ITERATIONS);
        byte[] sha256 = ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_256, pwBytes, salt, DEFAULT_ITERATIONS);
        byte[] sha512 = ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_512, pwBytes, salt, DEFAULT_ITERATIONS);
        long now = System.currentTimeMillis();
        UserDO user = UserDO.builder()
                .id(IdUtil.getSnowflakeNextId())
                .username(username)
                .passwordHashSha1(sha1)
                .passwordHashSha256(sha256)
                .passwordHashSha512(sha512)
                .salt(salt)
                .iterations(DEFAULT_ITERATIONS)
                .enabled(true)
                .remark(remark)
                .createTime(now)
                .updateTime(now)
                .build();
        DB.getInstance().execute(UserMapper.class, m -> {
            m.insert(user);
            return user;
        });
        return user;
    }

    public static boolean updatePassword(String username, String newPassword) {
        UserDO existing = findByUsername(username);
        if (existing == null) return false;
        byte[] salt = newSalt();
        byte[] pwBytes = newPassword.getBytes(StandardCharsets.UTF_8);
        existing.setSalt(salt);
        existing.setPasswordHashSha1(ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_1, pwBytes, salt, DEFAULT_ITERATIONS));
        existing.setPasswordHashSha256(ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_256, pwBytes, salt, DEFAULT_ITERATIONS));
        existing.setPasswordHashSha512(ScramServer.computeSaltedPassword(ScramMechanism.SCRAM_SHA_512, pwBytes, salt, DEFAULT_ITERATIONS));
        existing.setIterations(DEFAULT_ITERATIONS);
        existing.setUpdateTime(System.currentTimeMillis());
        DB.getInstance().execute(UserMapper.class, m -> m.updateById(existing));
        return true;
    }

    public static boolean setEnabled(String username, boolean enabled) {
        UserDO existing = findByUsername(username);
        if (existing == null) return false;
        existing.setEnabled(enabled);
        existing.setUpdateTime(System.currentTimeMillis());
        DB.getInstance().execute(UserMapper.class, m -> m.updateById(existing));
        return true;
    }

    public static boolean deleteUser(String username) {
        if (username == null) return false;
        return DB.getInstance().execute(UserMapper.class, m -> m.delete(
                new com.baomidou.mybatisplus.core.conditions.query.QueryWrapper<UserDO>()
                        .eq("username", username))) > 0;
    }

    public static int countUsers() {
        return DB.getInstance().execute(UserMapper.class, m -> Math.toIntExact(m.selectCount(null)));
    }
}
