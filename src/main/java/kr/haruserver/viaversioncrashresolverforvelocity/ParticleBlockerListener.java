package kr.haruserver.viaversioncrashresolverforvelocity;

import com.github.retrooper.packetevents.event.*;
import com.github.retrooper.packetevents.netty.buffer.ByteBufHelper;
import com.github.retrooper.packetevents.protocol.packettype.PacketType;
import com.velocitypowered.api.plugin.Plugin;
import io.netty.buffer.ByteBuf;
import org.jetbrains.annotations.NotNull;
import org.slf4j.Logger;

public class ParticleBlockerListener extends PacketListenerAbstract implements PacketListener {
    private final Logger logger;
    private static final int CRASH_THRESHOLD_BYTES = 100;

    public ParticleBlockerListener(Logger logger) {
        this.logger = logger;
    }

    @Override
    public void onPacketSend(PacketSendEvent event) {
        if (event.getPacketType() != PacketType.Play.Server.PARTICLE) {
            return;
        }

        Object rawBuf = event.getByteBuf();
        if (!(rawBuf instanceof ByteBuf buf)) return;

        if (buf.readableBytes() < 4) return;

        buf.markReaderIndex();
        try {
            byte firstByte = buf.readByte();

            if (firstByte == (byte) 0xFF || firstByte == (byte) 0x00) {
                event.setCancelled(true);
                int length = buf.writerIndex();
                buf.clear();
                buf.writeZero(length);
            }
        } catch (Exception e) {
            event.setCancelled(true);
        } finally {
            if (buf.refCnt() > 0) {
                buf.resetReaderIndex();
            }
        }
    }
}
