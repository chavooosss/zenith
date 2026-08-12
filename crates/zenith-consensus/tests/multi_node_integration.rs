//! Multi-node Raft integration testleri.
//!
//! 3 node'u in-process olarak ayağa kaldırır.
//! Aralarındaki mesaj iletimini bir router task üstlenir.
//! TCP yok — ama gerçek Raft state machine'leri birbirleriyle konuşuyor.

use std::collections::HashMap;
use std::time::Duration;

use tokio::sync::{mpsc, watch};
use tokio::time::timeout;

use zenith_consensus::{ConsensusEvent, RaftHandle, RaftMessage, RaftNode, Role};
use zenith_core::NodeId;

// ---------------------------------------------------------------------------
// Test altyapısı
// ---------------------------------------------------------------------------

/// 3-node cluster kurar ve router başlatır.
/// Döner: her node'un handle'ı + event receiver + shutdown sender.
struct ClusterFixture {
    handles: HashMap<NodeId, RaftHandle>,
    events: HashMap<NodeId, mpsc::Receiver<ConsensusEvent>>,
    shutdown_tx: watch::Sender<bool>,
}

impl ClusterFixture {
    fn new(node_ids: Vec<NodeId>) -> Self {
        let (shutdown_tx, _) = watch::channel(false);

        // Her node için: msg kanalı + event kanalı oluştur.
        let mut msg_rxs: Vec<mpsc::Receiver<(NodeId, RaftMessage)>> = Vec::new();
        let mut handles: HashMap<NodeId, RaftHandle> = HashMap::new();
        let mut events: HashMap<NodeId, mpsc::Receiver<ConsensusEvent>> = HashMap::new();
        let mut cmd_rxs = Vec::new();
        let mut nodes = Vec::new();

        for (i, &id) in node_ids.iter().enumerate() {
            let peers: Vec<NodeId> = node_ids
                .iter()
                .enumerate()
                .filter(|(j, _)| *j != i)
                .map(|(_, &nid)| nid)
                .collect();

            let (msg_tx, msg_rx) = mpsc::channel::<(NodeId, RaftMessage)>(256);
            let (event_tx, event_rx) = mpsc::channel::<ConsensusEvent>(64);

            let (node, handle, cmd_rx) = RaftNode::new(id, peers, msg_tx, event_tx);

            msg_rxs.push(msg_rx);
            handles.insert(id, handle);
            events.insert(id, event_rx);
            cmd_rxs.push((id, cmd_rx));
            nodes.push((id, node));
        }

        // Her node'un run döngüsünü başlat.
        let shutdown_rx = shutdown_tx.subscribe();
        for (id, node) in nodes {
            let (_, cmd_rx) =
                cmd_rxs.remove(cmd_rxs.iter().position(|(nid, _)| *nid == id).unwrap());
            let shutdown_rx = shutdown_rx.clone();
            tokio::spawn(node.run(cmd_rx, shutdown_rx));
        }

        // Router task: her node'un msg_rx'ini dinle, hedef node'a ilet.
        // handles'ı klonla — router borrow almaz, mesaj gönderimi için handle'ı kullanır.
        let handle_clones: HashMap<NodeId, RaftHandle> =
            handles.iter().map(|(&id, h)| (id, h.clone())).collect();

        for (src_id, mut msg_rx) in node_ids.into_iter().zip(msg_rxs) {
            let hc = handle_clones.clone();
            tokio::spawn(async move {
                while let Some((target_id, msg)) = msg_rx.recv().await {
                    if let Some(h) = hc.get(&target_id) {
                        let _ = h.handle_message(src_id, msg).await;
                    }
                }
            });
        }

        Self {
            handles,
            events,
            shutdown_tx,
        }
    }

    /// Cluster'ı kapat.
    fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
    }

    /// Herhangi bir node'dan BecameLeader eventi bekle.
    /// Lider olan node'un id'sini ve term'ini döner.
    async fn wait_for_leader(&mut self, timeout_secs: u64) -> (NodeId, u64) {
        // Tüm event receiver'larını aynı anda dinle.
        let node_ids: Vec<NodeId> = self.handles.keys().copied().collect();
        let deadline = Duration::from_secs(timeout_secs);

        timeout(deadline, async {
            loop {
                for &id in &node_ids {
                    // Non-blocking recv dene.
                    if let Ok(ConsensusEvent::BecameLeader { term }) =
                        self.events.get_mut(&id).unwrap().try_recv()
                    {
                        return (id, term);
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("timeout: leader seçilemedi")
    }

    /// Belirli bir node'dan EntryCommitted eventi bekle.
    async fn wait_for_commit(
        &mut self,
        node_id: NodeId,
        expected_index: u64,
        timeout_secs: u64,
    ) -> Vec<u8> {
        let rx = self.events.get_mut(&node_id).unwrap();
        timeout(Duration::from_secs(timeout_secs), async {
            loop {
                match rx.recv().await.unwrap() {
                    ConsensusEvent::EntryCommitted { index, command }
                        if index == expected_index =>
                    {
                        return command;
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("timeout: commit eventi gelmedi")
    }
}

// ---------------------------------------------------------------------------
// Testler
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_cluster_elects_leader() {
    let ids = vec![NodeId::new(), NodeId::new(), NodeId::new()];
    let mut cluster = ClusterFixture::new(ids.clone());

    let (leader_id, term) = cluster.wait_for_leader(5).await;

    assert!(term >= 1, "term en az 1 olmalı");
    assert!(ids.contains(&leader_id), "lider cluster üyesi olmalı");

    // Lider olan node'un rolü gerçekten Leader mı?
    let role = cluster.handles[&leader_id].role().await;
    assert_eq!(role, Role::Leader, "lider node'un rolü Leader olmalı");

    cluster.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_cluster_replicates_entry() {
    let ids = vec![NodeId::new(), NodeId::new(), NodeId::new()];
    let mut cluster = ClusterFixture::new(ids.clone());

    // Lider seçilsin.
    let (leader_id, _) = cluster.wait_for_leader(5).await;

    // Lider'a bir komut öner.
    let command = b"set key=value".to_vec();
    let index = cluster.handles[&leader_id]
        .propose(command.clone())
        .await
        .expect("propose başarısız olmamalı");

    // İlk kullanıcı komutu index 1 OLMAK ZORUNDA DEĞİL: lider seçilirken
    // Raft §5.4.2'nin canlılık gereği olarak kendi döneminde bir no-op ekler.
    // Test sabit indekse değil, propose'un döndürdüğü indekse bakar.
    assert!(index >= 1, "propose geçerli bir index döndürmeli");

    // Lider'da commit'i bekle.
    let committed = cluster.wait_for_commit(leader_id, index, 5).await;
    assert_eq!(committed, command, "commit edilen komut eşleşmeli");

    cluster.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_leader_propose_is_rejected() {
    let ids = vec![NodeId::new(), NodeId::new(), NodeId::new()];
    let mut cluster = ClusterFixture::new(ids.clone());

    let (leader_id, _) = cluster.wait_for_leader(5).await;

    // Lider olmayan bir node bul.
    let follower_id = *ids.iter().find(|&&id| id != leader_id).unwrap();

    let result = cluster.handles[&follower_id].propose(b"cmd".to_vec()).await;
    assert!(result.is_err(), "follower propose'u reddetmeli");

    cluster.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_cluster_handles_multiple_proposals() {
    let ids = vec![NodeId::new(), NodeId::new(), NodeId::new()];
    let mut cluster = ClusterFixture::new(ids);

    let (leader_id, _) = cluster.wait_for_leader(5).await;

    // 3 komut sırayla öner. Mutlak indeks yerine ARDIŞIKLIK doğrulanır —
    // lider seçilirken eklenen no-op başlangıcı kaydırır (Raft §5.4.2).
    let mut indices = Vec::new();
    for i in 1u64..=3 {
        let cmd = format!("cmd-{i}").into_bytes();
        let index = cluster.handles[&leader_id]
            .propose(cmd.clone())
            .await
            .expect("propose başarısız olmamalı");
        indices.push(index);
    }
    assert_eq!(indices[1], indices[0] + 1, "index'ler ardışık olmalı");
    assert_eq!(indices[2], indices[1] + 1, "index'ler ardışık olmalı");

    // 3. commit'i bekle (sıralı olduğu garanti).
    let committed = cluster.wait_for_commit(leader_id, indices[2], 5).await;
    assert_eq!(committed, b"cmd-3");

    cluster.shutdown();
}
