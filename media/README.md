# Wall 미디어 중계

통화·화면·시스템 오디오는 브로커에 내장된 SFU(`AgoraBroker.Sfu`, Elixir WebRTC)를 거쳐 전달된다. 각 브라우저는 SFU와 PeerConnection 하나만 맺고, SFU가 같은 통화 채널의 다른 참가자에게 RTP를 전달한다. 브라우저 구간은 계속 `iceTransportPolicy: relay`를 사용한다. 인증된 RTC 연결을 캔버스 연결에 바인딩한 뒤 Wall 브로커가 `rtc_peers.media_relay`로 단기 TURN 자격 증명을 전달한다. 공유 비밀값은 서버에만 두고 브라우저에는 만료 시각이 있는 사용자명과 HMAC 자격 증명만 보낸다. 12시간마다 인증된 소켓으로 갱신하며 서버 offer로 ICE를 재시작한다. 중계 설정이 없으면 통화 참여를 막는다.

```text
브라우저 ─ WSS/443 ─ Wall Nginx ─ Phoenix: 인증·참여·sfu_signal
브라우저 ─ TURN/TLS/443 ─ Wall Nginx stream ─ coturn (10.42.0.2)
                                                │ agora-media (internal)
                                     Phoenix SFU (10.42.0.3, UDP 50200–50999)
                                                │
다른 브라우저 ─ TURN/TLS/443 ─ Wall Nginx stream ─ coturn ─┘
```

coturn은 브라우저와 SFU 사이만 중계한다. 피어 허용 주소는 SFU의 `10.42.0.3` 하나뿐이므로 브라우저 쌍끼리의 직접 중계는 불가능하다. DTLS/SRTP는 브라우저와 SFU 사이에서 종료된다. SFU는 RTP를 디코딩·녹음·저장하지 않고 SSRC/페이로드 타입만 다시 써서 전달한다. 참가자당 연결과 TURN 할당이 1개이므로 방 인원 P에 대해 연결 수는 O(P)이다. SFU는 서버당 프로세스 하나에서 채널별로 전달하며, 수신 대역폭은 참가자마다 (P-1)개 스트림이다.

## 외부 포트와 격리

기존 호스트 Nginx의 TCP/443을 공유한다. stream이 TLS ClientHello의 SNI/ALPN으로 HTTP와 TURN을 구분하고 TLS를 종료하지 않은 채 전달한다. HTTP의 원본 IP는 PROXY protocol로 보존한다. `frelog.p-e.kr`에 대해 h2/http/1.1을 제시하는 연결은 웹, `stun.turn` 또는 ALPN 없는 연결은 TURN이다. ALPN을 보내지 않는 구형 HTTPS 클라이언트는 이 도메인의 웹 경로를 이용할 수 없으므로 관리 도구는 HTTP ALPN을 설정해야 한다.

- 기존 HTTPS 가상 호스트: `127.0.0.1:9443 ssl proxy_protocol`
- TURN: 내부 Docker 네트워크 `10.42.0.0/24`, 서비스 `10.42.0.2:5349`
- SFU: 같은 내부 네트워크의 브로커 `10.42.0.3`. `SFU_ICE_IP`가 설정되면 이 주소의 호스트 후보만 만들고 `SFU_ICE_PORTS`(기본 `50200-50999`) 범위의 UDP를 쓴다. 이 포트는 외부에 공개하지 않는다.
- TURN 컨테이너에 외부 공개 포트·외부 egress 없음. 추가 외부 UDP 포트 불필요.
- TURN의 peer 허용 주소는 SFU 주소 하나뿐이며 LAN·인터넷이나 다른 브라우저의 릴레이 주소로 임의 패킷을 전달하지 못한다.
- RTP/RTCP와 음성·화면·시스템 오디오는 max-bundle로 묶는다. 기본 할당 한도는 자격 증명당 64개, 전체 512개, 릴레이 포트 범위 49160–50159다.

서버가 여러 머신으로 늘면 이 설정을 그대로 복제하면 안 된다. 같은 캔버스·채널의 참가자는 같은 브로커 노드의 SFU 방에 있어야 하므로, 노드 간 SFU 연결(cascading) 또는 방 단위 라우팅과 그에 맞는 ICE/네트워크 구성을 먼저 추가해야 한다.

## 준비·시작

```sh
python3 scripts/setup-media.py
sudo apt-get install libnginx-mod-stream
# 기존 HTTPS 설정을 백업하고 변환한다. nginx -t 실패 시 원본 복구.
sudo python3 scripts/install-media-ingress.py
docker compose -f docker-compose.media.yml up -d --wait
./scripts/broker-docker.sh up
```

설정은 `.env`의 `MEDIA_RELAY_SECRET`, `MEDIA_RELAY_URLS`, `MEDIA_RELAY_CERT_DIR`와 무시되는 `.local-media/turnserver.conf`에 저장한다. 인증서 디렉터리에는 신뢰할 수 있는 `fullchain.pem`, `privkey.pem`이 필요하다. 브라우저 TURN 연결은 페이지의 개발용 인증서 예외와 별개로 인증서를 검증하므로 개발 환경에서도 신뢰 체인을 구성해야 한다.

설치 스크립트는 `/etc/letsencrypt/renewal-hooks/deploy/95-agora-media`도 등록한다. certbot 갱신 후 서비스 컨테이너를 재생성하여 교체된 인증서 파일을 다시 마운트한다. 이 시점의 활성 통화는 ICE 재연결이 발생할 수 있다.

Orchestra는 중계 설정 준비 → 중계 컨테이너 정상 여부 확인 → Phoenix 시작 순서로 실행한다. 브로커는 외부 네트워크 `agora-media`에 `10.42.0.3`으로 붙으므로 중계 compose가 먼저 네트워크를 만들어야 한다. 기존 설치는 `scripts/setup-media.py`를 다시 실행해 `allowed-peer-ip`를 SFU 주소로 바꾼 뒤 중계 컨테이너를 재생성한다. 호스트의 443 분기 설정과 신뢰할 수 있는 인증서 준비는 최초 한 번 별도로 수행한다. `10.42.0.0/24`가 기존 망과 충돌하지 않는지도 사전에 확인한다.

## 검증

브로커 `mix test`의 `test/sfu_test.exs`가 Elixir WebRTC 클라이언트 둘로 SFU를 거친 RTP 전달·PLI 전달·퇴장·세션 검증을 확인한다. 배포된 스택은 FE의 `tests/integration/voice-sfu.mjs`가 실제 Chrome으로 TLS/443 TURN → coturn → SFU 경로를 검증한다(선택 후보가 relay이고 원격 주소가 SFU인지, 440Hz 톤의 수신 RMS, 음소거·음량, 화면 공유 디코딩, 중도 입장, 퇴장, ICE 재시작). 계정 없이 실행하도록 `broker/scripts/sfu_e2e_bridge.exs`를 실행 중인 브로커에 `rpc`로 띄우며, 이 브리지는 접속 한 번을 처리한 뒤 최대 5분 안에 종료된다. 자격 증명은 출력하지 않는다.

프로토콜과 자격 증명 형식: [coturn 공식 문서](https://github.com/coturn/coturn/wiki/turnserver), [TURN REST 자격 증명](https://github.com/coturn/coturn/blob/master/examples/scripts/restapi/secure_relay_secret.sh), [Elixir WebRTC](https://hexdocs.pm/ex_webrtc).
