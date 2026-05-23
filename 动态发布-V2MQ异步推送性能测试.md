# 动态发布 V2：MQ 异步推送性能测试

## 测试目标

V1 同步推送在所有粉丝写入 Redis 后才返回，用户等待时间长。V2 引入 RocketMQ：发布动态时只写 MySQL + 发 MQ 消息即返回，后台消费者异步完成 fanout。

## 测试环境

| 项目 | 详情 |
|------|------|
| 设备 | MacBook Air 15" / M4 / 24GB |
| JDK | 1.8.0_451 |
| Spring Boot | 2.5.1 |
| 消息队列 | RocketMQ 4.9（本地单机） |
| Redis | 本地单机（Lettuce） |
| MySQL | 本地单机（HikariCP） |

## V2 架构流程

```
用户发布动态
    ↓
UserMomentsService.addUserMoments()     ← 生产者
    ├─ 写 MySQL（t_user_moments）
    └─ syncSendMsg → RocketMQ            ← 返回（用户等待至此）
           ↓
    ═══════ 异步分界线 ═══════
           ↓
    momentsConsumer 消费                 ← 后台线程
    ├─ getUserFansSimple(userId)         ← 查粉丝 ID
    └─ for each fan: Redis GET+SET      ← fanout 写 Redis
```

## 核心代码

### 生产者（UserMomentsService.java）

```java
public void addUserMoments(UserMoment userMoment) throws Exception {
    userMoment.setCreateTime(new Date());
    userMomentsDao.addUserMoments(userMoment);          // ① 写 MySQL
    Message msg = new Message(TOPIC_MOMENTS, ...);       // ② 发 MQ
    RocketMQUtil.syncSendMsg(producer, msg);             // ③ 返回
}
```

### 消费者（RocketMQConfig.java）

```java
// ④ 消费消息
UserMoment userMoment = 反序列化(msg);
List<UserFollowing> fanList = getUserFansSimple(userId);  // ⑤ 查粉丝 ID

// ⑥ 遍历写 Redis
for (UserFollowing fan : fanList) {
    String key = "subscribed-" + fan.getUserId();
    String old = redisTemplate.opsForValue().get(key);
    List<UserMoment> list = 解析(old) or new ArrayList<>();
    list.add(userMoment);
    redisTemplate.opsForValue().set(key, toJson(list));
}
```

## 实测结果

| 粉丝数 | 生产者耗时（用户等待） | 消费者耗时（后台） |
|--------|---------------------|-------------------|
| 1,000 | ~30 ms | ~268 ms |
| 10,000 | ~35 ms | ~1,031 ms |
| 100,000 | **40 ms** | **7,307 ms** |

> 生产者耗时基本恒定（仅 DB insert + MQ send），不随粉丝数增长。消费者耗时 = V1 完整耗时（同样的查询和 fanout 逻辑）。

## V1 vs V2 对比（10万粉丝）

| | V1 同步推送 | V2 MQ 异步推送 |
|------|------------|-------------|
| DB 查粉丝 | 251 ms（用户等） | 251 ms（后台） |
| Redis fanout | 7,056 ms（用户等） | 7,056 ms（后台） |
| **用户等待时间** | **7,307 ms** | **40 ms** |
| 体验 | 页面卡 7.3 秒后返回 | 瞬间返回"发布成功" |

## V2 结论

**MQ 异步化将用户等待从 7.3 秒降到 40 毫秒，约 180 倍提升。** fanout 工作从请求线程剥离到后台消费者，用户无需等待所有粉丝写入完成。

但消费者仍然要遍历全部粉丝写 Redis（10 万约 7s，1000 万约 12 分钟），这是后续 V3 推拉结合要解决的问题。

## 代码位置

| 文件 | 行号 | 内容 |
|------|------|------|
| `UserMomentsService.java` | 42-48 | `addUserMoments()` 生产者 |
| `RocketMQConfig.java` | 54-85 | `momentsConsumer` 消费者 |
| `UserFollowingService.java` | - | `getUserFansSimple()` 查粉丝 ID |
