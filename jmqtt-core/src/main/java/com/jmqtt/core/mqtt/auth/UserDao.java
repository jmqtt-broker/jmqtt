package com.jmqtt.core.mqtt.auth;

import cn.hutool.core.util.IdUtil;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.jmqtt.core.mqtt.store.persist.DB;
import com.jmqtt.core.mqtt.store.persist.mapper.UserMapper;
import com.jmqtt.core.mqtt.store.persist.po.UserDO;
import lombok.extern.slf4j.Slf4j;

import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import java.security.SecureRandom;
import java.util.List;

@Slf4j
public class UserDao {

    public static final int DEFAULT_SALT_LEN = 16;
    public static final int DEFAULT_ITERATIONS = 4096;
    public static final int DEFAULT_KEY_LEN = 256;
    public static final String PBKDF2_ALGO = "PBKDF2WithHmacSHA256";

    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    public static byte[] hashPassword(String password, byte[] salt, int iterations) {
        try {
            PBEKeySpec spec = new PBEKeySpec(password.toCharArray(), salt, iterations, DEFAULT_KEY_LEN);
            SecretKeyFactory factory = SecretKeyFactory.getInstance(PBKDF2_ALGO);
            return factory.generateSecret(spec).getEncoded();
        } catch (Exception e) {
            throw new RuntimeException("PBKDF2 password hash failed", e);
        }
    }

    public static byte[] newSalt() {
        byte[] salt = new byte[DEFAULT_SALT_LEN];
        SECURE_RANDOM.nextBytes(salt);
        return salt;
    }

    public static boolean verifyPassword(String rawPassword, byte[] passwordHash, byte[] salt, int iterations) {
        if (rawPassword == null || passwordHash == null || salt == null) {
            return false;
        }
        byte[] computed = hashPassword(rawPassword, salt, iterations);
        return constantTimeEquals(passwordHash, computed);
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
        byte[] hash = hashPassword(password, salt, DEFAULT_ITERATIONS);
        long now = System.currentTimeMillis();
        UserDO user = UserDO.builder()
                .id(IdUtil.getSnowflakeNextId())
                .username(username)
                .passwordHash(hash)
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
        byte[] hash = hashPassword(newPassword, salt, DEFAULT_ITERATIONS);
        existing.setSalt(salt);
        existing.setPasswordHash(hash);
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
