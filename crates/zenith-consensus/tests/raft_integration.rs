use std::time::Duration;

use tokio::sync::{mpsc, watch};
use tokio::time::timeout;

use zenith_consensus::{ConsensusEvent, RaftMessage, RaftNode, Role};
use zenith_core::NodeId;

#[tokio::test]
async fn single_node_becomes_leader() {
    let id = NodeId::new();
    let (msg_tx, _msg_rx) = mpsc::channel::<(NodeId, RaftMessage)>(128);
    let (event_tx, mut event_rx) = mpsc::channel(64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let (node, handle, cmd_rx) = RaftNode::new(id, vec![], msg_tx, event_tx);
    tokio::spawn(node.run(cmd_rx, shutdown_rx));

    let event = timeout(Duration::from_secs(2), event_rx.recv())
        .await
        .expect("2 saniye içinde event gelmeli")
        .expect("channel kapanmadı");

    assert!(
        matches!(event, ConsensusEvent::BecameLeader { .. }),
        "tek node lider olmalı, gelen: {event:?}"
    );
    assert_eq!(handle.role().await, Role::Leader);

    shutdown_tx.send(true).unwrap();
}

#[tokio::test]
async fn single_node_can_propose() {
    let id = NodeId::new();
    let (msg_tx, _msg_rx) = mpsc::channel::<(NodeId, RaftMessage)>(128);
    let (event_tx, mut event_rx) = mpsc::channel(64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let (node, handle, cmd_rx) = RaftNode::new(id, vec![], msg_tx, event_tx);
    tokio::spawn(node.run(cmd_rx, shutdown_rx));

    timeout(Duration::from_secs(2), async {
        loop {
            if let ConsensusEvent::BecameLeader { .. } = event_rx.recv().await.unwrap() {
                break;
            }
        }
    })
    .await
    .expect("lider olmalı");

    // İlk kullanıcı komutu index 1 OLMAK ZORUNDA DEĞİL: lider seçilirken
    // Raft §5.4.2'nin canlılık gereği olarak kendi döneminde bir no-op ekler.
    let index = handle.propose(b"set x=1".to_vec()).await.unwrap();
    assert!(index >= 1, "propose geçerli bir index döndürmeli");

    // İlk commit edilen entry liderin no-op'udur; kendi komutumuzu bekle.
    let committed = timeout(Duration::from_secs(2), async {
        loop {
            if let ConsensusEvent::EntryCommitted {
                index: committed_index,
                command,
            } = event_rx.recv().await.unwrap()
            {
                if committed_index == index {
                    break (committed_index, command);
                }
            }
        }
    })
    .await
    .expect("commit eventi gelmeli");

    assert_eq!(committed.0, index);
    assert_eq!(committed.1, b"set x=1");

    shutdown_tx.send(true).unwrap();
}

#[tokio::test]
async fn non_leader_propose_returns_error() {
    let id = NodeId::new();
    let peer = NodeId::new();
    let (msg_tx, _msg_rx) = mpsc::channel::<(NodeId, RaftMessage)>(128);
    let (event_tx, _event_rx) = mpsc::channel(64);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let (node, handle, cmd_rx) = RaftNode::new(id, vec![peer], msg_tx, event_tx);
    tokio::spawn(node.run(cmd_rx, shutdown_rx));

    let result = handle.propose(b"cmd".to_vec()).await;
    assert!(result.is_err(), "follower propose reddetmeli");

    shutdown_tx.send(true).unwrap();
}
