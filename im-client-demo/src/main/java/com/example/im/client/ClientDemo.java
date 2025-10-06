package com.example.im.client;

import com.example.im.protocol.*;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Scanner;
import java.util.UUID;

public class ClientDemo {
    private static final Logger log = LoggerFactory.getLogger(ClientDemo.class);

    public static void main(String[] args) throws InterruptedException {
    String user = args.length > 0 && args[0] != null && !args[0].isBlank()
        ? args[0]
        : System.getProperty("userId", "u1");
        EventLoopGroup group = new NioEventLoopGroup();
        try {
            Bootstrap b = new Bootstrap();
            b.group(group)
                .channel(NioSocketChannel.class)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline p = ch.pipeline();
                        p.addLast(new LengthFieldBasedFrameDecoder(1024 * 1024,0,4,0,4)); // 帧解码器：处理TCP粘包
                        p.addLast(new LengthFieldPrepender(4)); // 帧编码器：添加长度帧
                        p.addLast(new SimpleChannelInboundHandler<io.netty.buffer.ByteBuf>() {
                            @Override
                            protected void channelRead0(ChannelHandlerContext ctx, io.netty.buffer.ByteBuf byteBuf) throws Exception {
                                byte[] arr = new byte[byteBuf.readableBytes()];
                                byteBuf.readBytes(arr);
                                Envelope env = Envelope.parseFrom(arr);
                                log.info("RECV type={} seq={} payload={}", env.getType(), env.getSequence(), env.getBodyCase());
                            }

                            @Override
                            public void channelActive(ChannelHandlerContext ctx) {
                                Envelope auth = Envelope.newBuilder()
                                        .setType(MsgType.AUTH)
                                        .setAuth(Auth.newBuilder().setToken(user).setDeviceId("dev-1").build())
                                        .build();
                                write(ctx, auth);
                            }

                            private void write(ChannelHandlerContext ctx, Envelope env) {
                                byte[] data = env.toByteArray();
                                ctx.writeAndFlush(io.netty.buffer.Unpooled.wrappedBuffer(data));
                            }
                        });
                    }
                });
            Channel ch = b.connect("127.0.0.1",8081).sync().channel();
            log.info("Client {} connected", user);
            Scanner scanner = new Scanner(System.in);
            while (true) {
                String line = scanner.nextLine();
                if ("quit".equalsIgnoreCase(line)) {
                    ch.close();
                    break;
                }
                // format: to:content
                String[] arr = line.split(":",2);
                if (arr.length < 2) {
                    log.warn("Input format to:content");
                    continue;
                }
                String to = arr[0];
                String content = arr[1];
                Envelope env = Envelope.newBuilder()
                        .setType(MsgType.TEXT)
                        .setMsgId(UUID.randomUUID().toString())
                        .setConversationId(conversationId(user,to))
                        .setText(TextMessage.newBuilder().setFrom(user).setTo(to).setGroup(false).setContent(content).build())
                        .setTimestamp(System.currentTimeMillis())
                        .build();
                byte[] data = env.toByteArray();
                ch.writeAndFlush(io.netty.buffer.Unpooled.wrappedBuffer(data));
            }
        } finally {
            group.shutdownGracefully();
        }
    }

    private static String conversationId(String a, String b) {
        return a.compareTo(b) < 0 ? a + "_" + b : b + "_" + a;
    }
}
