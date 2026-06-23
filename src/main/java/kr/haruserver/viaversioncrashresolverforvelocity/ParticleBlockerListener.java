package kr.haruserver.viaversioncrashresolverforvelocity;

import com.github.retrooper.packetevents.event.PacketListener;
import com.github.retrooper.packetevents.event.PacketListenerAbstract;
import com.github.retrooper.packetevents.event.PacketSendEvent;
import com.github.retrooper.packetevents.protocol.packettype.PacketType;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.slf4j.Logger;

public class ParticleBlockerListener extends PacketListenerAbstract implements PacketListener {
    private final Logger logger;

    public ParticleBlockerListener(Logger logger) {
        this.logger = logger;
    }

    @Override
    public void onPacketSend(PacketSendEvent event) {
        if (event.getPacketType() != PacketType.Play.Server.PARTICLE) {
            return;
        }

        ByteBuf originalBuf = (ByteBuf) event.getByteBuf();
        if (originalBuf == null) return;

        try {
            // 1. 현재 버퍼에 담긴 전체 데이터 길이를 확인합니다.
            int totalLength = originalBuf.readableBytes();

            // 2. [핵심] 클라이언트가 9바이트가 남는다고 했으므로,
            // 전체 길이에서 9를 뺀 '순수 데이터' 영역만 타겟으로 잡습니다.
            if (totalLength > 9) {
                int cleanLength = totalLength - 9;

                // 3. Unpooled를 사용하여 9바이트가 제거된 완전히 새로운 버퍼를 생성합니다.
                ByteBuf cleanBuf = Unpooled.buffer(cleanLength);

                // 4. 원본의 시작점부터 cleanLength만큼만 바이트를 복사합니다.
                // (뒤에 남은 9바이트는 이 과정에서 버려집니다.)
                cleanBuf.writeBytes(originalBuf, originalBuf.readerIndex(), cleanLength);

                // 5. 읽기 위치를 0으로 맞추고 이벤트에 적용합니다.
                cleanBuf.readerIndex(0);
                event.setByteBuf(cleanBuf);

                // 6. Proxy가 다시 인코딩하면서 쓰레기를 붙이지 못하게 막습니다.
                event.markForReEncode(false);
            }

        } catch (Exception e) {
            // 만약 여기서도 에러가 나면 튕김 방지를 위해 패킷을 취소합니다.
            event.setCancelled(true);
            logger.error("파티클 9바이트 강제 제거 실패: " + e.getMessage());
        }
    }
}