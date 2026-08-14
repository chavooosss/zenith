//! Wire messages exchanged between Zenith nodes.

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use zenith_core::{ChunkKey, NodeId, NodeInfo, Port, ProtocolVersion};

/// Protocol magic on the TCP framing layer.
pub const FRAME_MAGIC: [u8; 4] = *b"ZNTH";

/// Current wire protocol version.
pub const WIRE_VERSION: u8 = 1;

/// Minimum supported wire protocol version.
pub const MIN_WIRE_VERSION: u8 = 1;

/// Maximum supported wire protocol version.
pub const MAX_WIRE_VERSION: u8 = 1;

/// Gelen versiyon destekleniyor mu kontrol eder.
#[must_use]
pub fn is_version_supported(version: u8) -> bool {
    version >= MIN_WIRE_VERSION && version <= MAX_WIRE_VERSION
}

// ---------------------------------------------------------------------------
// Bu node'un yeteneği (el sıkışmaya eklenir)
// ---------------------------------------------------------------------------

/// Bu sürecin kendi yeteneği. Açılışta bir kez yazılır.
///
/// Süreç başına tek bir değer olduğu ve el sıkışma ~20 farklı yerde kurulduğu
/// için, `NodeCapability`'yi tüm çağrı yollarından geçirmek yerine burada
/// tutuluyor. `WireMessage::handshake()` bunu otomatik ekler.
static LOCAL_CAPABILITY: std::sync::OnceLock<zenith_core::NodeCapability> =
    std::sync::OnceLock::new();

/// Bu node'un yeteneğini kaydeder — orchestrator açılışta bir kez çağırır.
/// İkinci çağrı yok sayılır.
pub fn set_local_capability(cap: zenith_core::NodeCapability) {
    let _ = LOCAL_CAPABILITY.set(cap);
}

/// Kayıtlı yerel yetenek (henüz ayarlanmadıysa `None`).
#[must_use]
pub fn local_capability() -> Option<zenith_core::NodeCapability> {
    LOCAL_CAPABILITY.get().cloned()
}

/// Messages sent over the framed TCP transport.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireMessage {
    Ping {
        node_id: NodeId,
        at: u64,
    },
    Pong {
        node_id: NodeId,
        at: u64,
    },
    Handshake {
        info: NodeInfo,
        /// Gönderenin statik yetenekleri (CPU/RAM/OS + özellik bayrakları).
        ///
        /// Eskiden yetenek YALNIZCA UDP discovery anonsuyla yayılıyordu. Peer'ı
        /// doğrudan bağlantıyla (seed_peers, NAT, Docker) tanıyan node onun
        /// yeteneğini hiç öğrenemiyordu. `CONSENSUS_VOTER` bayrağı bu bilgiye
        /// dayandığı için, seed ile kurulan kümelerde her peer sessizce learner
        /// sayılıyor ve quorum 1'e düşüyordu — yani gerçek consensus olmuyordu.
        ///
        /// `Option` + `serde(default)`: bu alanı göndermeyen eski sürümlerle
        /// el sıkışma bozulmaz.
        #[serde(default)]
        capability: Option<zenith_core::NodeCapability>,
    },

    /// Sender pushes a chunk to the peer.
    ChunkPush {
        key: ChunkKey,
        size: u64,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },

    /// Receiver acknowledges a chunk push.
    ChunkPushAck {
        key: ChunkKey,
        /// None = success, Some(msg) = error
        error: Option<String>,
    },

    /// Requester asks the peer to send a chunk.
    ChunkRequest {
        key: ChunkKey,
        from: NodeId,
    },

    /// `ChunkRequest`'e verilen yanıt.
    ///
    /// `ChunkPush`/`ChunkPushAck` çiftinin okuma yönündeki karşılığı. Bu mesaj
    /// eklenene kadar `ChunkRequest` sadece loglanıyordu; parça okuma yolu
    /// şifreli kanalda hiç bitirilmemişti ve API katmanı bunu düz HTTP ile
    /// telafi ediyordu.
    ///
    /// `error` Some ise `data` boştur.
    ChunkResponse {
        key: ChunkKey,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
        /// None = parça bulundu, Some(msg) = bulunamadı ya da okunamadı.
        error: Option<String>,
    },

    /// "Bu parçalardan hangileri sende var?"
    ///
    /// Bir dosyanın kaç parçasının kümede yaşadığını saymak için kullanılır.
    /// Parça başına ayrı soru sormak yerine tek mesajda toplu sorulur; peer
    /// başına tek gidiş-dönüş yeter.
    ChunkHaveRequest {
        from: NodeId,
        keys: Vec<ChunkKey>,
    },

    /// `ChunkHaveRequest`'e yanıt: sorulanlardan SAHİP OLUNANLAR.
    ///
    /// Yalnızca var olanlar döner (boolean dizisi yerine); hem daha küçük hem
    /// de sıra kaymasına karşı bağışık.
    ChunkHaveResponse {
        present: Vec<ChunkKey>,
    },

    /// Follower, bir KV yazmasını lidere iletir.
    ///
    /// Yazmalar consensus'tan geçmek zorunda ama sadece lider propose
    /// edebilir. İsteği lider olmayan bir node alırsa komutu peer'lara
    /// iletir; lider kabul eder, diğerleri `NotLeader` döner.
    ///
    /// `command` opaque: `KvCommand::encode()` çıktısı. zenith-net'in KV
    /// semantiğini bilmesine gerek yok — raft payload'ında olduğu gibi.
    KvForward {
        from: NodeId,
        #[serde(with = "serde_bytes")]
        command: Vec<u8>,
    },

    /// `KvForward`'a verilen yanıt.
    ///
    /// `error` Some ise komut uygulanmadı (çoğunlukla "bu node lider değil").
    KvForwardResponse {
        /// Raft log index'i — başarılıysa.
        index: Option<u64>,
        error: Option<String>,
    },

    /// Raft consensus RPC — payload, serde_json ile encode edilmiş RaftMessage'dır.
    /// zenith-net zenith-consensus'a bağımlı olmamak için payload opaque tutulur.
    RaftConsensus {
        /// Gönderen node.
        from: NodeId,
        /// serde_json::to_vec(&RaftMessage) çıktısı.
        #[serde(with = "serde_bytes")]
        payload: Vec<u8>,
    },

    /// Follower → Leader: grid key isteği.
    KeyRequest {
        /// İsteği yapan node.
        from: NodeId,
    },

    /// Leader → Follower: grid key yanıtı.
    KeyResponse {
        /// Leader node id.
        from: NodeId,
        /// AES-256 key — 32 byte. TLS yoksa plaintext gider.
        #[serde(with = "serde_bytes")]
        key_bytes: Vec<u8>,
    },

    /// Node → Cluster: anlık yük bilgisi broadcast'ı.
    /// Her node periyodik olarak kendi yükünü tüm peer'lara gönderir.
    NodeLoadBroadcast {
        from: NodeId,
        load: zenith_core::NodeLoad,
    },
    /// Scheduler → Executor: task ataması.
    TaskAssign {
        from: NodeId,
        task: zenith_core::Task,
        /// Kriptografik fence token — GridKey'den türetilmiş, generation'a bağlı.
        #[serde(default)]
        fence_token: Option<Vec<u8>>,
    },

    /// Executor → Scheduler: task sonucu.
    TaskResultMsg {
        result: zenith_core::TaskResult,
    },

    /// Node → Cluster: task state değişimi gossip'i.
    /// State değiştiğinde anında broadcast edilir (reactive push).
    TaskStateGossip {
        from: NodeId,
        task_id: zenith_core::TaskId,
        status: zenith_core::TaskStatus,
        generation: u32,
        assigned_to: Option<NodeId>,
        at: u64,
    },

    /// Anti-entropy: state digest karşılaştırması.
    AntiEntropyDigest {
        from: NodeId,
        /// SHA-256 digest of all task states.
        digest: Vec<u8>,
        /// Toplam task sayısı.
        count: u64,
    },

    /// Anti-entropy: digest uyuşmazlığında tam state sync.
    AntiEntropySync {
        from: NodeId,
        /// Tüm task state'leri.
        tasks: Vec<AntiEntropyTask>,
    },
}

/// Anti-entropy sync'te gönderilen task state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AntiEntropyTask {
    pub task_id: zenith_core::TaskId,
    pub status: zenith_core::TaskStatus,
    pub generation: u32,
    pub assigned_to: Option<NodeId>,
    pub updated_at: u64,
    pub updated_by: NodeId,
}

/// UDP discovery announce payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiscoveryAnnounce {
    pub node_id: NodeId,
    pub name: String,
    pub comm_addr: std::net::SocketAddr,
    #[serde(default)]
    pub api_port: Port,
    pub protocol_version: ProtocolVersion,
    /// When true, peers must use TLS on the comm port.
    #[serde(default)]
    pub use_tls: bool,
    /// Node'un kaynak ve yetenek bilgisi.
    /// `None` = eski node (capability desteği yok) — backward compat.
    #[serde(default)]
    pub capability: Option<zenith_core::NodeCapability>,
}

impl DiscoveryAnnounce {
    #[must_use]
    pub fn from_node(info: &NodeInfo, use_tls: bool) -> Self {
        Self {
            node_id: info.id,
            name: info.name.clone(),
            comm_addr: info.listen_addr,
            api_port: info.api_port,
            protocol_version: info.protocol_version,
            use_tls,
            capability: None,
        }
    }

    /// Capability ile birlikte announce oluşturur.
    #[must_use]
    pub fn from_node_with_capability(
        info: &NodeInfo,
        use_tls: bool,
        capability: zenith_core::NodeCapability,
    ) -> Self {
        Self {
            capability: Some(capability),
            ..Self::from_node(info, use_tls)
        }
    }

    #[must_use]
    pub fn to_peer_address(&self) -> zenith_core::PeerAddress {
        zenith_core::PeerAddress {
            node_id: self.node_id,
            addr: self.comm_addr,
        }
    }
}

/// Converts raw bytes into a `ChunkPush` message.
impl WireMessage {
    /// Bu node'un kayıtlı yeteneğini otomatik ekleyerek el sıkışma üretir.
    ///
    /// El sıkışmayı elle kurmak yerine bunu kullanın: `capability` alanını
    /// doldurmayı unutmak, karşı tarafın bu node'u learner sanmasına ve
    /// quorum'un sessizce küçülmesine yol açar.
    #[must_use]
    pub fn handshake(info: NodeInfo) -> Self {
        Self::Handshake {
            info,
            capability: local_capability(),
        }
    }

    #[must_use]
    pub fn chunk_push(key: ChunkKey, data: Bytes) -> Self {
        Self::ChunkPush {
            size: data.len() as u64,
            key,
            data: data.to_vec(),
        }
    }
}
