package com.jmqtt.core.mqtt.auth.scram;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

public enum ScramMechanism {

    SCRAM_SHA_1("SCRAM-SHA-1", "SHA-1"),
    SCRAM_SHA_256("SCRAM-SHA-256", "SHA-256"),
    SCRAM_SHA_512("SCRAM-SHA-512", "SHA-512");

    private final String name;
    private final String javaAlgorithm;

    ScramMechanism(String name, String javaAlgorithm) {
        this.name = name;
        this.javaAlgorithm = javaAlgorithm;
    }

    public String getName() {
        return name;
    }

    public String getJavaAlgorithm() {
        return javaAlgorithm;
    }

    public static ScramMechanism fromName(String name) {
        if (name == null) {
            return null;
        }
        for (ScramMechanism m : values()) {
            if (m.name.equalsIgnoreCase(name)) {
                return m;
            }
        }
        return null;
    }

    public byte[] hash(byte[] data) {
        try {
            MessageDigest md = MessageDigest.getInstance(javaAlgorithm);
            return md.digest(data);
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
    }
}
