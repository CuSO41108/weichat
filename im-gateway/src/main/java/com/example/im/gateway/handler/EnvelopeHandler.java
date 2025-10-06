package com.example.im.gateway.handler;

import com.example.im.protocol.*;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.util.AttributeKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 临时最小可运行：
 * 粘包处理已由 LengthFieldBasedFrameDecoder 完成，这里简单把字节直接当作 protobuf 反序列化。
 * 真实情况：应自定义头部(魔数/版本/压缩)，这里先省略。
 */
public class EnvelopeHandler extends SimpleChannelInboundHandler<ByteBuf> {
    private static final Logger log = LoggerFactory.getLogger(EnvelopeHandler.class);
    // 临时在线用户：userId -> Channel
    private static final Map<String, Channel> ONLINE = new ConcurrentHashMap<>();
    // 离线消息临时存放 (userId -> 队列)，MVP 仅内存；后续可迁移 Redis List
    private static final Map<String, java.util.Queue<Envelope>> OFFLINE = new ConcurrentHashMap<>();
    // 会话序列 (conversationId -> seq)
    private static final Map<String, java.util.concurrent.atomic.AtomicLong> SEQ = new ConcurrentHashMap<>();
    // 认证状态
    private static final AttributeKey<String> ATTR_USER = AttributeKey.valueOf("userId");

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, ByteBuf msg) throws Exception {
        byte[] arr = new byte[msg.readableBytes()];
        msg.readBytes(arr);
        Envelope envelope = Envelope.parseFrom(arr);
        switch (envelope.getType()) {
            case AUTH -> handleAuth(ctx, envelope.getAuth());
            case TEXT -> handleText(ctx, envelope);
            case HEARTBEAT -> handleHeartbeat(ctx, envelope);
            case ACK -> handleAck(envelope.getAck());
            default -> log.warn("Unsupported type: {}", envelope.getType());
        }
    }

    private void handleAuth(ChannelHandlerContext ctx, Auth auth) {
        // 简化：直接把 token 当作 userId
        String userId = auth.getToken();
    ONLINE.put(userId, ctx.channel());
    ctx.channel().attr(ATTR_USER).set(userId);
        log.info("User {} authenticated.", userId);
        Envelope resp = Envelope.newBuilder()
                .setType(MsgType.AUTH_RESP)
                .setAuthResp(AuthResp.newBuilder().setSuccess(true).setCode(0).setMessage("OK").setServerTime(System.currentTimeMillis()).build())
                .build();
        write(ctx, resp);
    }

    private void handleText(ChannelHandlerContext ctx, Envelope env) {
        if (!isAuthed(ctx)) {
            log.warn("Received TEXT from unauthenticated channel, discard");
            return;
        }
        TextMessage tm = env.getText();
        if (!tm.getGroup()) {
            Channel target = ONLINE.get(tm.getTo());
            if (target != null && target.isActive()) {
                long seq = nextSeq(env.getConversationId());
                Envelope deliver = Envelope.newBuilder(env)
                        .setSequence(seq)
                        .build();
                target.writeAndFlush(wrap(deliver));
                // 发送 ACK 给发送方表示服务器接收
                Envelope ack = Envelope.newBuilder()
                        .setType(MsgType.ACK)
                        .setAck(Ack.newBuilder().setAckMsgId(env.getMsgId()).setReceiveTime(System.currentTimeMillis()).setServer(true).build())
                        .build();
                write(ctx, ack);
            } else {
                log.info("User {} offline, store to offline queue.", tm.getTo());
                OFFLINE.computeIfAbsent(tm.getTo(), k -> new java.util.concurrent.ConcurrentLinkedQueue<>())
                        .add(env);
            }
        } else {
            log.info("Group message not implemented in MVP");
        }
    }

    private void handleHeartbeat(ChannelHandlerContext ctx, Envelope env) {
        // 简单回应一个 ACK型心跳或原样返回
        Envelope pong = Envelope.newBuilder()
                .setType(MsgType.HEARTBEAT)
                .setHeartbeat(Heartbeat.newBuilder().setClientTime(System.currentTimeMillis()).build())
                .build();
        write(ctx, pong);
    }

    private void handleAck(Ack ack) {
        log.debug("Client ACK msgId={} receiveTime={}", ack.getAckMsgId(), ack.getReceiveTime());
    }

    private void write(ChannelHandlerContext ctx, Envelope env) {
        ctx.channel().writeAndFlush(wrap(env));
    }

    private ByteBuf wrap(Envelope env) {
        byte[] data = env.toByteArray();
        return Unpooled.wrappedBuffer(data);
    }

    private boolean isAuthed(ChannelHandlerContext ctx) {
        return ctx.channel().attr(ATTR_USER).get() != null;
    }

    private long nextSeq(String conversationId) {
        if (conversationId == null || conversationId.isEmpty()) {
            return System.currentTimeMillis();
        }
        return SEQ.computeIfAbsent(conversationId, k -> new java.util.concurrent.atomic.AtomicLong(0)).incrementAndGet();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        String user = ctx.channel().attr(ATTR_USER).get();
        if (user != null) {
            ONLINE.remove(user);
            log.info("User {} disconnected", user);
        }
        super.channelInactive(ctx);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        log.error("Exception in pipeline", cause);
        ctx.close();
    }
}
