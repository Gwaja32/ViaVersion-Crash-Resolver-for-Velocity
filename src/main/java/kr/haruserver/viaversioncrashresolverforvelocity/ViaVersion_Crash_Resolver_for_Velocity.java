package kr.haruserver.viaversioncrashresolverforvelocity;

import com.github.retrooper.packetevents.PacketEvents;
import com.github.retrooper.packetevents.PacketEventsAPI;
import com.github.retrooper.packetevents.event.PacketEvent;
import com.github.retrooper.packetevents.event.PacketListener;
import com.github.retrooper.packetevents.event.PacketListenerPriority;
import com.github.retrooper.packetevents.settings.PacketEventsSettings;
import com.google.inject.Inject;
import com.velocitypowered.api.event.proxy.ProxyInitializeEvent;
import com.velocitypowered.api.event.Subscribe;
import com.velocitypowered.api.plugin.Plugin;
import com.velocitypowered.api.proxy.ProxyServer;
import com.velocitypowered.api.scheduler.Scheduler;
import org.slf4j.Logger;

import java.util.concurrent.TimeUnit;

@Plugin(
        id = "viaversion_crash_resolver_for_velocity",
        name = "ViaVersion_Crash_Resolver_for_Velocity",
        version = BuildConstants.VERSION,
        authors = {"Gwaja32"}
)
public class ViaVersion_Crash_Resolver_for_Velocity {

    private final ProxyServer server;
    private final Logger logger;

    @Inject
    public ViaVersion_Crash_Resolver_for_Velocity(ProxyServer server, Logger logger) {
        this.server = server;
        this.logger = logger;
    }

    @Subscribe
    public void onProxyInitialization(ProxyInitializeEvent event) {
        server.getScheduler()
                .buildTask(this, () -> {
                    try {
                        PacketEventsSettings settings = PacketEvents.getAPI().getSettings();
                        settings.reEncodeByDefault(false).checkForUpdates(false);
                        PacketEvents.getAPI().init();
                        PacketEvents.getAPI().getEventManager().registerListener(
                                new ParticleBlockerListener(logger),
                                PacketListenerPriority.HIGHEST
                        );

                        logger.info("Particle Blocker Handler 설정 완료.");
                    } catch (Exception e) {
                        logger.error("Error during delayed Particle Blocker registration:", e);
                    }
                })
                .delay(1, TimeUnit.SECONDS) // 1초 지연
                .schedule();
    }
}
