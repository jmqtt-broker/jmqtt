package com.jmqtt.core.mqtt.store.persist;

import cn.hutool.core.util.StrUtil;
import com.baomidou.mybatisplus.annotation.DbType;
import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.MybatisSqlSessionFactoryBuilder;
import com.baomidou.mybatisplus.extension.plugins.MybatisPlusInterceptor;
import com.baomidou.mybatisplus.extension.plugins.inner.PaginationInnerInterceptor;
import com.jmqtt.core.mqtt.store.persist.mapper.*;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.ibatis.jdbc.ScriptRunner;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.SqlSession;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.ibatis.transaction.TransactionFactory;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.h2.jdbcx.JdbcConnectionPool;

import javax.sql.DataSource;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.sql.Connection;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

@Slf4j
public class DB {

    private static final DB localStore;

    @Getter
    private DataSource dataSource;

    @Getter
    private SqlSessionFactory sqlSessionFactory;

    private final AtomicBoolean start = new AtomicBoolean(false);

    static {
        localStore = new DB();
    }

    private DB() {
    }

    public static DB getInstance() {
        return localStore;
    }

    public static void startDB(DataSource dataSource, String dbFilePath) {
        localStore.start(dataSource, dbFilePath);
    }

    private void start(DataSource dataSource, String dbFilePath) {
        if (this.start.compareAndSet(false, true)) {
            DbType dbType;
            if (dataSource != null) {
                this.dataSource = dataSource;
                log.info("user dataSource starting...");
                try (Connection conn = dataSource.getConnection()) {
                    String dbName = conn.getMetaData().getDatabaseProductName();
                    if ("H2".equalsIgnoreCase(dbName)) {
                        dbType = DbType.H2;
                    } else if ("MySQL".equalsIgnoreCase(dbName)) {
                        dbType = DbType.MYSQL;
                    } else if ("PostgreSQL".equalsIgnoreCase(dbName)) {
                        dbType = DbType.POSTGRE_SQL;
                    } else {
                        throw new RuntimeException("db type not support: " + dbName);
                    }
                } catch (Exception e) {
                    log.error("get db name error.", e);
                    throw new RuntimeException("get db name error.");
                }
            } else {
                String localStoreUrl = StrUtil.format("jdbc:h2:file:{}/jmqtt;AUTO_SERVER=true;MODE=MYSQL;DATABASE_TO_LOWER=TRUE;WRITE_DELAY=500;LOCK_MODE=0;CACHE_SIZE=131072", dbFilePath);
                String localStoreUsername = "root";
                String localStorePassword = "123456";
                this.dataSource = JdbcConnectionPool.create(localStoreUrl, localStoreUsername, localStorePassword);
                log.info("local dataSource starting...");
                dbType = DbType.H2;
            }

            TransactionFactory transactionFactory = new JdbcTransactionFactory();
            Environment environment = new Environment("jmqtt_development", transactionFactory, this.dataSource);

            MybatisConfiguration configuration = new MybatisConfiguration(environment);
            configuration.setMapUnderscoreToCamelCase(true);

            MybatisPlusInterceptor mpInterceptor = new MybatisPlusInterceptor();
            mpInterceptor.addInnerInterceptor(new PaginationInnerInterceptor(dbType));
            configuration.addInterceptor(mpInterceptor);

            registerMappers(configuration);

            this.sqlSessionFactory = new MybatisSqlSessionFactoryBuilder().build(configuration);

            try {
                initSqlScript(this.dataSource);
            } catch (Exception e) {
                log.error("init sql error.", e);
                throw new RuntimeException("init sql error.");
            }
            log.info("dataSource started.");
        }
    }

    private void registerMappers(MybatisConfiguration configuration) {
        configuration.addMapper(BrokerConfigMapper.class);
        configuration.addMapper(BrokerMapper.class);
        configuration.addMapper(OfflineMessageMapper.class);
        configuration.addMapper(RetainMessageMapper.class);
        configuration.addMapper(ScheduleTaskMapper.class);
        configuration.addMapper(SessionMapper.class);
        configuration.addMapper(SubscriptionMapper.class);
        configuration.addMapper(UserMapper.class);
        configuration.addMapper(WillMessageMapper.class);
    }

    private void initSqlScript(DataSource dataSource) throws Exception {
        InputStream is = null;
        try (Connection conn = dataSource.getConnection()) {
            String dbName = conn.getMetaData().getDatabaseProductName();
            String initSql;
            if ("H2".equalsIgnoreCase(dbName) || "MySQL".equalsIgnoreCase(dbName)) {
                initSql = "sql/jmqtt_local.sql";
            } else if ("PostgreSQL".equalsIgnoreCase(dbName)) {
                initSql = "sql/jmqtt_pgsql.sql";
            } else {
                log.warn("unSupport db type: {}", dbName);
                throw new RuntimeException("unSupport db type: " + dbName);
            }
            is = this.getClass().getClassLoader().getResourceAsStream(initSql);
            if (is == null) {
                throw new RuntimeException("sql script not found!");
            }
            ScriptRunner runner = new ScriptRunner(conn);
            runner.setLogWriter(null);
            runner.setAutoCommit(true);
            runner.runScript(new InputStreamReader(is));
            is.close();
        } finally {
            if (is != null) {
                is.close();
            }
        }
    }

    public <R> R operate(DBCallback<R> dbCallback) {
        try (SqlSession sqlSession = this.sqlSessionFactory.openSession(true)) {
            return dbCallback.operate(sqlSession);
        }
    }

    public <T, R> R execute(Class<T> clazz, Function<T, R> func) {
        try (SqlSession sqlSession = this.sqlSessionFactory.openSession(true)) {
            return func.apply(sqlSession.getMapper(clazz));
        }
    }

    public <R> R batchOperate(DBCallback<R> dbCallback) {
        try (SqlSession sqlSession = this.sqlSessionFactory.openSession(org.apache.ibatis.session.ExecutorType.BATCH, false)) {
            R result = dbCallback.operate(sqlSession);
            sqlSession.commit();
            sqlSession.clearCache();
            return result;
        } catch (Exception e) {
            throw new RuntimeException("Batch DB operate failed", e);
        }
    }

}
