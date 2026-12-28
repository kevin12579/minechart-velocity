package kr.minechart.velocity;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.inject.Inject;
import com.velocitypowered.api.command.CommandSource;
import com.velocitypowered.api.command.SimpleCommand;
import com.velocitypowered.api.event.EventHandler;
import com.velocitypowered.api.event.Subscribe;
import com.velocitypowered.api.event.connection.DisconnectEvent;
import com.velocitypowered.api.event.connection.PostLoginEvent;
import com.velocitypowered.api.event.proxy.ProxyInitializeEvent;
import com.velocitypowered.api.event.proxy.ProxyShutdownEvent;
import com.velocitypowered.api.plugin.annotation.DataDirectory;
import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.ProxyServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.kyori.adventure.text.Component;
import org.slf4j.Logger;

/**
 * 마인차트 플러그인 — Velocity 프록시용.
 *
 * <ul>
 *   <li>1분마다 마인차트에 신호를 보낸다: 네트워크 전체 동접 · 그 사이의 접속/퇴장 · 확인한 추천 번호.
 *   <li>보티파이어(VotifierPlus · NuVotifier 의 Velocity 판)로 온 마인차트 추천을 기억했다가, 신호의 응답으로 받은
 *       "아직 확인 안 된 추천"과 닉네임으로 맞춰 확인한다.
 *   <li>보상은 주지 않는다. 프록시는 아이템을 줄 수 없다 — 보상은 백엔드 서버의 보상 플러그인(VotingPlugin 등)이 준다.
 * </ul>
 *
 * <p>Velocity 의 이벤트는 여러 스레드에서 온다. 상태는 {@code this} 로 잠그고, HTTP 는 잠금 밖에서 보낸다.
 *
 * <p>ponytail: 받은 추천 · 처리한 번호는 메모리에만 둔다. 프록시가 재시작되면 그 사이의 추천은 '전달 확인'이 안 된 채로
 * 남는다(보상과는 상관없다). 문제가 되면 Spigot 판처럼 파일에 남긴다.
 */
public final class MinechartVelocity {

    private static final String SERVICE = "minechart.kr";
    private static final long RECEIVED_TTL_MILLIS = 48L * 3600 * 1000;
    private static final int HANDLED_MAX = 1000;
    /** 마인차트가 신호 하나에서 받는 접속 · 퇴장 이벤트 수(서버 쪽 한도와 같다). */
    private static final int MAX_EVENTS_PER_BEAT = 500;
    private static final int MAX_EVENTS_QUEUED = 5000;
    private static final int MAX_ONLINE_LIST = 2000;

    private final ProxyServer proxy;
    private final Logger logger;
    private final Path dataDirectory;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final AtomicBoolean sending = new AtomicBoolean();

    // ── 다음 신호에 실어 보낼 것 ──
    private final List<JsonObject> events = new ArrayList<>();
    private final Set<Long> confirms = new LinkedHashSet<>();
    /** 보티파이어로 받았지만 아직 추천 번호를 못 맞춘 것. "소문자닉네임|받은시각". */
    private final List<String> received = new ArrayList<>();
    /** 확인을 끝낸 추천 번호. */
    private final Set<Long> handled = new LinkedHashSet<>();

    private volatile Properties config = new Properties();
    private volatile String status = "아직 신호를 보내지 않았어요";
    private String lastProblem = "";
    private String version = "?";

    @Inject
    public MinechartVelocity(ProxyServer proxy, Logger logger, @DataDirectory Path dataDirectory) {
        this.proxy = proxy;
        this.logger = logger;
        this.dataDirectory = dataDirectory;
    }

    @Subscribe
    public void onInitialize(ProxyInitializeEvent event) {
        loadConfig();
        version = proxy.getPluginManager().fromInstance(this)
                .flatMap(container -> container.getDescription().getVersion()).orElse("?");
        listenToVotifier();
        proxy.getCommandManager().register(
                proxy.getCommandManager().metaBuilder("minechart").plugin(this).build(), new MinechartCommand());
        if (key().isEmpty()) {
            logger.warn("api-key 가 비어 있어요. 마인차트 대시보드 › 플러그인 연동에서 받은 키를 config.properties 에 넣고 /minechart reload 하세요.");
        }
        proxy.getScheduler().buildTask(this, this::heartbeat).delay(2, TimeUnit.SECONDS).repeat(1, TimeUnit.MINUTES).schedule();
    }

    @Subscribe
    public void onShutdown(ProxyShutdownEvent event) {
        String key = key();
        if (key.isEmpty()) {
            return;
        }
        String body;
        synchronized (this) {
            for (Player player : proxy.getAllPlayers()) {
                queue("QUIT", player);
            }
            body = payload(true).toString();
        }
        try {
            post(key, body, 3);
        } catch (IOException | InterruptedException | RuntimeException ignored) {
            // 못 보내도 괜찮다 — 마인차트가 신호가 끊긴 것을 보고 접속 기록을 닫는다
        }
    }

    // ── 접속 · 퇴장 ──────────────────────────────────────────

    @Subscribe
    public void onLogin(PostLoginEvent event) {
        synchronized (this) {
            queue("JOIN", event.getPlayer());
        }
    }

    @Subscribe
    public void onDisconnect(DisconnectEvent event) {
        // 로그인을 마친 사람만. 같은 계정의 중복 접속이 튕긴 것으로 지금 있는 사람의 기록을 닫지 않는다
        DisconnectEvent.LoginStatus login = event.getLoginStatus();
        if (login != DisconnectEvent.LoginStatus.SUCCESSFUL_LOGIN
                && login != DisconnectEvent.LoginStatus.PRE_SERVER_JOIN) {
            return;
        }
        synchronized (this) {
            queue("QUIT", event.getPlayer());
        }
    }

    private void queue(String type, Player player) {
        JsonObject event = new JsonObject();
        event.addProperty("type", type);
        event.addProperty("uuid", player.getUniqueId().toString());
        event.addProperty("name", player.getUsername());
        event.addProperty("at", System.currentTimeMillis());
        events.add(event);
        // 마인차트에 오래 닿지 못하면 끝없이 쌓인다. 가장 오래된 것부터 버린다
        if (events.size() > MAX_EVENTS_QUEUED) {
            events.remove(0);
        }
    }

    // ── 신호 ─────────────────────────────────────────────────

    private void heartbeat() {
        String key = key();
        if (key.isEmpty() || !sending.compareAndSet(false, true)) {
            return;
        }
        try {
            String body;
            int sentEvents;
            List<Long> sentConfirms;
            synchronized (this) {
                body = payload(false).toString();
                sentEvents = Math.min(events.size(), MAX_EVENTS_PER_BEAT);
                sentConfirms = new ArrayList<>(confirms);
            }
            String response = post(key, body, 5);
            synchronized (this) {
                // 마인차트가 받았다. 보낸 만큼만 지운다 — 보내는 사이에 쌓인 것은 다음 번에 간다
                events.subList(0, Math.min(sentEvents, events.size())).clear();
                confirms.removeAll(sentConfirms);
                answer(response);
            }
        } catch (IOException | RuntimeException e) {
            problem(e.getMessage() == null ? e.toString() : e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            sending.set(false);
        }
    }

    private JsonObject payload(boolean shuttingDown) {
        JsonObject json = new JsonObject();
        json.addProperty("pluginVersion", version);
        json.addProperty("serverVersion", proxy.getVersion().getName() + " " + proxy.getVersion().getVersion());
        json.addProperty("onlinePlayers", shuttingDown ? 0 : proxy.getPlayerCount());
        json.addProperty("maxPlayers", proxy.getConfiguration().getShowMaxPlayers());
        // 마인차트는 접속자 목록으로 "지금 없는 사람의 열린 기록"을 닫는다. 목록이 2,000명을 넘거나, 밀린 이벤트를
        // 나눠 보내는 중이면(옛 접속 이벤트가 지금 시각으로 닫혀 플레이 시간이 부풀려진다) 목록을 빼고 보낸다
        if (shuttingDown || (proxy.getPlayerCount() <= MAX_ONLINE_LIST && events.size() <= MAX_EVENTS_PER_BEAT)) {
            JsonArray online = new JsonArray();
            if (!shuttingDown) {
                for (Player player : proxy.getAllPlayers()) {
                    online.add(player.getUniqueId().toString());
                }
            }
            json.add("online", online);
        }
        JsonArray queued = new JsonArray();
        for (JsonObject event : events.subList(0, Math.min(events.size(), MAX_EVENTS_PER_BEAT))) {
            queued.add(event);
        }
        json.add("events", queued);
        JsonArray ids = new JsonArray();
        for (Long id : confirms) {
            ids.add(id);
        }
        json.add("confirms", ids);
        JsonObject features = new JsonObject();
        features.addProperty("voteRewards", false); // 마인차트가 이 서버의 재전송을 플러그인 몫으로 미루지 않게
        json.add("features", features);
        return json;
    }

    /**
     * 신호의 응답: 아직 확인 안 된 추천 목록. 보티파이어로 받은 것만 확인한다 — 보티파이어가 놓친 것(overdue)은 보상할
     * 수단이 없으니 그대로 둔다(마인차트가 다시 보낸다). 후원 · 환불 · 사전예약 이벤트는 프록시에서 다루지 않는다.
     */
    private void answer(String response) {
        JsonObject data = JsonParser.parseString(response).getAsJsonObject().getAsJsonObject("data");
        String serverName = data.get("serverName").getAsString();
        if (!lastProblem.isEmpty() || status.startsWith("아직")) {
            logger.info("마인차트에 연결됐어요: {}", serverName);
        }
        lastProblem = "";
        status = "연결됨 · " + serverName;
        for (JsonElement element : data.getAsJsonArray("votes")) {
            JsonObject vote = element.getAsJsonObject();
            long id = vote.get("id").getAsLong();
            if (handled.contains(id)) {
                confirms.add(id); // 지난 확인이 마인차트에 닿지 않았다. 다시 알린다
            } else if (takeReceived(vote.get("nickname").getAsString())) {
                handled.add(id);
                confirms.add(id);
                Iterator<Long> oldest = handled.iterator();
                while (handled.size() > HANDLED_MAX) {
                    oldest.next();
                    oldest.remove();
                }
            }
        }
    }

    /** 같은 말을 1분마다 찍지 않는다. 사유가 바뀔 때만. */
    private synchronized void problem(String message) {
        status = "연결 안 됨 · " + message;
        if (!message.equals(lastProblem)) {
            logger.warn("마인차트에 신호를 보내지 못했어요: {}", message);
            lastProblem = message;
        }
    }

    private String post(String key, String body, int timeoutSeconds) throws IOException, InterruptedException {
        String base = config.getProperty("api-url", "https://minechart.kr").trim();
        HttpRequest request = HttpRequest.newBuilder(URI.create(base + "/v1/plugin/heartbeat"))
                .timeout(Duration.ofSeconds(timeoutSeconds))
                .header("Content-Type", "application/json; charset=utf-8")
                .header("X-Api-Key", key)
                .header("User-Agent", "Minechart-Velocity/" + version)
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (response.statusCode() == 200) {
            return response.body();
        }
        // 마인차트가 사유를 한국어로 돌려준다(키가 틀림 · 대시보드에서 꺼져 있음 …)
        String reason = "HTTP " + response.statusCode();
        try {
            reason = JsonParser.parseString(response.body()).getAsJsonObject()
                    .getAsJsonObject("error").get("message").getAsString();
        } catch (RuntimeException ignored) {
            // 마인차트가 아닌 것(프록시 · 방화벽)이 답했다
        }
        throw new IOException(reason);
    }

    // ── 추천 전달 확인 ────────────────────────────────────────

    /**
     * 보티파이어 이벤트를 리플렉션으로 듣는다. 컴파일 의존이 없어 VotifierPlus · NuVotifier 어느 쪽이든 되고(둘 다 같은
     * 이벤트 클래스를 낸다), 보티파이어가 없어도 플러그인이 켜진다(그때는 접속 통계만 보낸다).
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private void listenToVotifier() {
        Class eventClass;
        try {
            eventClass = Class.forName("com.vexsoftware.votifier.velocity.event.VotifierEvent");
        } catch (ClassNotFoundException e) {
            logger.warn("보티파이어(VotifierPlus 또는 NuVotifier)가 없어요. 추천 전달 확인 없이 접속 기록만 보내요.");
            return;
        }
        proxy.getEventManager().register(this, eventClass, (EventHandler) event -> {
            try {
                Object vote = event.getClass().getMethod("getVote").invoke(event);
                String service = String.valueOf(vote.getClass().getMethod("getServiceName").invoke(vote));
                String username = String.valueOf(vote.getClass().getMethod("getUsername").invoke(vote));
                onVote(service, username);
            } catch (ReflectiveOperationException e) {
                logger.warn("보티파이어 투표를 읽지 못했어요: {}", e.toString());
            }
        });
    }

    private synchronized void onVote(String service, String username) {
        // 다른 추천 사이트의 투표는 그 사이트를 맡은 플러그인의 일이다
        if (!SERVICE.equalsIgnoreCase(service) || username.isEmpty()) {
            return;
        }
        received.add(username.toLowerCase(Locale.ROOT) + "|" + System.currentTimeMillis());
    }

    private boolean takeReceived(String nickname) {
        String prefix = nickname.toLowerCase(Locale.ROOT) + "|";
        long expired = System.currentTimeMillis() - RECEIVED_TTL_MILLIS;
        boolean found = false;
        for (Iterator<String> it = received.iterator(); it.hasNext(); ) {
            String entry = it.next();
            if (Long.parseLong(entry.substring(entry.lastIndexOf('|') + 1)) < expired) {
                it.remove();
            } else if (!found && entry.startsWith(prefix)) {
                it.remove();
                found = true;
            }
        }
        return found;
    }

    // ── 설정 · 명령어 ────────────────────────────────────────

    private String key() {
        return config.getProperty("api-key", "").trim();
    }

    /** @return 읽었으면 true. 못 읽으면 지금 쓰던 설정을 그대로 둔다 */
    private boolean loadConfig() {
        Path file = dataDirectory.resolve("config.properties");
        try {
            if (Files.notExists(file)) {
                Files.createDirectories(dataDirectory);
                try (InputStream defaults = getClass().getResourceAsStream("/config.properties")) {
                    Files.copy(defaults, file);
                }
            }
            Properties loaded = new Properties();
            try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
                loaded.load(reader);
            }
            config = loaded;
            if (key().isEmpty()) {
                status = "연결 안 됨 · config.properties 의 api-key 가 비어 있어요";
            }
            return true;
        } catch (IOException | IllegalArgumentException e) { // IllegalArgument: 역슬래시 u 뒤가 잘못된 것
            logger.error("config.properties 를 읽지 못했어요. 파일이 UTF-8 인지 확인하세요: {}", e.toString());
            return false;
        }
    }

    private final class MinechartCommand implements SimpleCommand {
        @Override
        public void execute(Invocation invocation) {
            String[] args = invocation.arguments();
            CommandSource source = invocation.source();
            if (args.length == 1 && args[0].equalsIgnoreCase("reload")) {
                if (!loadConfig()) {
                    source.sendMessage(Component.text("[마인차트] 설정 파일을 읽지 못했어요. 이전 설정을 그대로 써요(자세한 내용은 콘솔)."));
                    return;
                }
                source.sendMessage(Component.text("[마인차트] 설정을 다시 읽었어요."));
                proxy.getScheduler().buildTask(MinechartVelocity.this, MinechartVelocity.this::heartbeat).schedule();
            } else if (args.length == 1 && args[0].equalsIgnoreCase("status")) {
                source.sendMessage(Component.text("[마인차트] " + status));
            } else {
                source.sendMessage(Component.text("[마인차트] /minechart <status|reload>"));
            }
        }

        @Override
        public boolean hasPermission(Invocation invocation) {
            return invocation.source().hasPermission("minechart.admin");
        }
    }
}
