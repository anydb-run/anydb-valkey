use super::*;

#[test]
fn named_database_multi_exec_commits_in_bound_data_scope() {
  block_on(async {
    let fx = named_dbs().await;
    let scope_a = named_scope(&fx.a);
    let scope_b = named_scope(&fx.b);
    let db7 = DatabaseId::new(7);
    let mut s_a = login(&fx.srv, 1, &fx.user_a, "db-fixture").await;
    let mut s_b = login(&fx.srv, 2, &fx.user_b, "db-fixture").await;
    assert!(
      run_ok(
        &fx.srv,
        &mut s_a,
        &[DB_CREATE, "1", "42", "0", "1", "valkey", "orders", HASH],
      )
      .await
      .starts_with(b"-ERR unknown command"),
      "named database logins must not reach management commands"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["SELECT", "7"]).await,
      b"+OK\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut s_b, &["SELECT", "7"]).await,
      b"+OK\r\n"
    );
    let v1 = vec![b'a'; STRING_CHUNK_BYTES + 8];
    let v2 = vec![b'b'; STRING_CHUNK_BYTES + 8];
    for session in [&mut s_a, &mut s_b] {
      assert_eq!(
        run_cmd(&fx.srv, session, &[b"SET", b"big", &v1]).await.0,
        b"+OK\r\n"
      );
    }
    let b_keys_before = scoped_key_li(&fx.cluster, &fx.space, scope_b);
    let org_keys_before = scoped_key_li(&fx.cluster, &fx.space, fx.org);
    let b_ts_before = session_write_ts(&s_b, scope_b, db7);
    assert!(b_ts_before > 0);

    assert_eq!(run_ok(&fx.srv, &mut s_a, &["MULTI"]).await, b"+OK\r\n");
    assert_eq!(
      run_cmd(&fx.srv, &mut s_a, &[b"SET", b"big", &v2]).await.0,
      b"+QUEUED\r\n"
    );
    assert_eq!(run_ok(&fx.srv, &mut s_a, &["EXEC"]).await, b"*1\r\n+OK\r\n");
    assert_eq!(
      run_cmd(&fx.srv, &mut s_a, &[b"GET", b"big"]).await.0,
      bulk(&v2)
    );
    assert_eq!(
      run_cmd(&fx.srv, &mut s_b, &[b"GET", b"big"]).await.0,
      bulk(&v1)
    );

    let commit_ts = session_write_ts(&s_a, scope_a, db7);
    assert!(commit_ts > 0, "named EXEC must record its bound write ts");
    assert_eq!(
      session_write_ts(&s_a, fx.org, db7),
      0,
      "named EXEC must not record a write under the real organization"
    );
    assert_eq!(session_write_ts(&s_b, scope_b, db7), b_ts_before);
    let queue_a = gc_queue_scope(&fx.cluster, &fx.space, scope_a);
    assert_eq!(queue_a.len(), 1, "named overwrite must enqueue one GC task");
    let (task_org, phys, version, queue_ts) = queue_a[0];
    assert_eq!(task_org, scope_a);
    assert_eq!(phys, PhysDb::identity(7));
    assert_eq!(queue_ts, commit_ts);
    let stamp =
      load_stamp(&fx.cluster, &fx.space, scope_a, phys, version).expect("named GC commit stamp");
    assert_eq!(stamp.state, GC_STAMP_FINALIZED);
    assert_eq!(stamp.commit_ts.get(), commit_ts);
    assert_eq!(
      scoped_key_li(&fx.cluster, &fx.space, scope_b),
      b_keys_before,
      "sibling named database must stay untouched"
    );
    assert_eq!(
      scoped_key_li(&fx.cluster, &fx.space, fx.org),
      org_keys_before,
      "real organization namespace must stay untouched"
    );
    assert!(gc_queue_scope(&fx.cluster, &fx.space, fx.org).is_empty());

    // Plain overwrite on the sibling database stays in its own bound scope.
    let a_keys_before = scoped_key_li(&fx.cluster, &fx.space, scope_a);
    let v3 = vec![b'c'; STRING_CHUNK_BYTES + 8];
    assert_eq!(
      run_cmd(&fx.srv, &mut s_b, &[b"SET", b"big", &v3]).await.0,
      b"+OK\r\n"
    );
    assert_eq!(
      run_cmd(&fx.srv, &mut s_b, &[b"GET", b"big"]).await.0,
      bulk(&v3)
    );
    let plain_ts = session_write_ts(&s_b, scope_b, db7);
    assert!(plain_ts > b_ts_before);
    let queue_b = gc_queue_scope(&fx.cluster, &fx.space, scope_b);
    let (plain_org, plain_phys, plain_version, plain_queue_ts) = queue_b
      .iter()
      .copied()
      .find(|&(_, _, _, ts)| ts == plain_ts)
      .expect("plain overwrite must enqueue a GC task at its commit ts");
    assert_eq!(plain_org, scope_b);
    assert_eq!(plain_phys, PhysDb::identity(7));
    assert_eq!(plain_queue_ts, plain_ts);
    let plain_stamp = load_stamp(&fx.cluster, &fx.space, scope_b, plain_phys, plain_version)
      .expect("plain GC commit stamp");
    assert_eq!(plain_stamp.state, GC_STAMP_FINALIZED);
    assert_eq!(plain_stamp.commit_ts.get(), plain_ts);
    assert_eq!(
      scoped_key_li(&fx.cluster, &fx.space, scope_a),
      a_keys_before,
      "plain sibling overwrite must not touch the first named database"
    );
    assert_eq!(
      run_cmd(&fx.srv, &mut s_a, &[b"GET", b"big"]).await.0,
      bulk(&v2)
    );
  });
}

#[test]
fn named_database_multi_exec_covers_switch_discard_rollback_limit_reauth() {
  block_on(async {
    let fx = named_dbs().await;
    let scope_a = named_scope(&fx.a);
    let scope_b = named_scope(&fx.b);
    let mut s_a = login(&fx.srv, 1, &fx.user_a, "db-fixture").await;
    let mut s_b = login(&fx.srv, 2, &fx.user_b, "db-fixture").await;
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["SELECT", "7"]).await,
      b"+OK\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut s_b, &["SELECT", "7"]).await,
      b"+OK\r\n"
    );

    // A queued SELECT switches the logical database inside the same bound scope.
    assert_eq!(run_ok(&fx.srv, &mut s_a, &["MULTI"]).await, b"+OK\r\n");
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["SELECT", "8"]).await,
      b"+QUEUED\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["SET", "switch", "v"]).await,
      b"+QUEUED\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["EXEC"]).await,
      b"*2\r\n+OK\r\n+OK\r\n"
    );
    assert_eq!(s_a.db_id.get(), 8);
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["GET", "switch"]).await,
      b"$1\r\nv\r\n"
    );
    assert!(session_write_ts(&s_a, scope_a, DatabaseId::new(8)) > 0);
    assert_eq!(session_write_ts(&s_a, scope_a, DatabaseId::new(7)), 0);
    assert_eq!(session_write_ts(&s_a, fx.org, DatabaseId::new(8)), 0);
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["SELECT", "7"]).await,
      b"+OK\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["GET", "switch"]).await,
      b"$-1\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut s_b, &["SELECT", "8"]).await,
      b"+OK\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut s_b, &["GET", "switch"]).await,
      b"$-1\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut s_b, &["SELECT", "7"]).await,
      b"+OK\r\n"
    );

    // DISCARD leaves no write and no write timestamp.
    assert_eq!(run_ok(&fx.srv, &mut s_a, &["MULTI"]).await, b"+OK\r\n");
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["SET", "discard", "v"]).await,
      b"+QUEUED\r\n"
    );
    assert_eq!(run_ok(&fx.srv, &mut s_a, &["DISCARD"]).await, b"+OK\r\n");
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["GET", "discard"]).await,
      b"$-1\r\n"
    );
    assert_eq!(session_write_ts(&s_a, scope_a, DatabaseId::new(7)), 0);

    // A pre-commit runtime failure rolls back and does not advance the timestamp.
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["HSET", "h", "f", "v"]).await,
      b":1\r\n"
    );
    let ts_before = session_write_ts(&s_a, scope_a, DatabaseId::new(7));
    assert!(ts_before > 0);
    assert_eq!(run_ok(&fx.srv, &mut s_a, &["MULTI"]).await, b"+OK\r\n");
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["SET", "rollback", "1"]).await,
      b"+QUEUED\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["INCR", "h"]).await,
      b"+QUEUED\r\n"
    );
    assert!(
      run_ok(&fx.srv, &mut s_a, &["EXEC"])
        .await
        .starts_with(b"-EXECABORT")
    );
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["GET", "rollback"]).await,
      b"$-1\r\n"
    );
    assert_eq!(
      session_write_ts(&s_a, scope_a, DatabaseId::new(7)),
      ts_before
    );

    // Exceeding the queue bound aborts without touching data or timestamp.
    assert_eq!(run_ok(&fx.srv, &mut s_a, &["MULTI"]).await, b"+OK\r\n");
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["SET", "overflow", "1"]).await,
      b"+QUEUED\r\n"
    );
    let mut limited = false;
    for _ in 0..1_024 {
      let reply = run_ok(&fx.srv, &mut s_a, &["PING"]).await;
      if reply.starts_with(b"-ERR MULTI queue exceeded") {
        limited = true;
        break;
      }
      assert_eq!(reply, b"+QUEUED\r\n");
    }
    assert!(limited, "queue bound must reject the overflowing command");
    assert!(
      run_ok(&fx.srv, &mut s_a, &["EXEC"])
        .await
        .starts_with(b"-EXECABORT")
    );
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["GET", "overflow"]).await,
      b"$-1\r\n"
    );
    assert_eq!(
      session_write_ts(&s_a, scope_a, DatabaseId::new(7)),
      ts_before
    );

    // Reauthentication binds later transactions to the new named database scope.
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["AUTH", &fx.user_b, "db-fixture"]).await,
      b"+OK\r\n"
    );
    assert_eq!(s_a.database_id(), Some(fx.b.resource.db_id));
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["SELECT", "7"]).await,
      b"+OK\r\n"
    );
    assert_eq!(run_ok(&fx.srv, &mut s_a, &["MULTI"]).await, b"+OK\r\n");
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["SET", "reauth", "v"]).await,
      b"+QUEUED\r\n"
    );
    assert_eq!(run_ok(&fx.srv, &mut s_a, &["EXEC"]).await, b"*1\r\n+OK\r\n");
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["GET", "reauth"]).await,
      b"$1\r\nv\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut s_b, &["GET", "reauth"]).await,
      b"$1\r\nv\r\n"
    );
    assert!(session_write_ts(&s_a, scope_b, DatabaseId::new(7)) > 0);
    assert_eq!(
      session_write_ts(&s_a, scope_a, DatabaseId::new(7)),
      0,
      "scope switch reauthentication clears the previous data scope"
    );
    assert_eq!(session_write_ts(&s_a, fx.org, DatabaseId::new(7)), 0);
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["AUTH", &fx.user_a, "db-fixture"]).await,
      b"+OK\r\n"
    );
    assert_eq!(session_write_ts(&s_a, scope_b, DatabaseId::new(7)), 0);
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["SELECT", "7"]).await,
      b"+OK\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut s_a, &["GET", "reauth"]).await,
      b"$-1\r\n"
    );
  });
}

#[test]
fn named_database_multi_exec_conflict_retry_commits_once() {
  block_on(async {
    let fx = named_dbs().await;
    let scope_a = named_scope(&fx.a);
    let mut session = login(&fx.srv, 1, &fx.user_a, "db-fixture").await;
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["SELECT", "7"]).await,
      b"+OK\r\n"
    );
    assert_eq!(run_ok(&fx.srv, &mut session, &["MULTI"]).await, b"+OK\r\n");
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["SET", "retry", "v"]).await,
      b"+QUEUED\r\n"
    );
    let prewrite_before = fx.cluster.prewrite_call_cnt();
    fx.cluster.inject_prewrite_conflict();
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["EXEC"]).await,
      b"*1\r\n+OK\r\n"
    );
    assert!(
      fx.cluster.prewrite_call_cnt() >= prewrite_before + 2,
      "conflicting EXEC must replay its commit"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["GET", "retry"]).await,
      b"$1\r\nv\r\n"
    );
    let commit_ts = session_write_ts(&session, scope_a, DatabaseId::new(7));
    assert!(commit_ts > 0, "retried EXEC must record its bound write ts");
    assert_eq!(session_write_ts(&session, fx.org, DatabaseId::new(7)), 0);
  });
}

#[test]
fn unbound_database_multi_exec_stays_in_organization_scope() {
  block_on(async {
    let (data, space) = data_backend("valkey");
    let cluster = data.cluster().clone();
    let auth = seeded_auth(8, org_store(), ORG, Some("pw"), 1, 0);
    let srv = server_data(auth, data, space.clone());
    let mut session = login(&srv, 1, "default", "pw").await;
    let org = session.org_id();
    assert!(org.get() != 0 && org.get() & NAMED == 0);
    assert_eq!(
      run_ok(&srv, &mut session, &["SELECT", "7"]).await,
      b"+OK\r\n"
    );
    let v1 = vec![b'p'; STRING_CHUNK_BYTES + 8];
    let v2 = vec![b'q'; STRING_CHUNK_BYTES + 8];
    assert_eq!(
      run_cmd(&srv, &mut session, &[b"SET", b"big", &v1]).await.0,
      b"+OK\r\n"
    );
    assert_eq!(run_ok(&srv, &mut session, &["MULTI"]).await, b"+OK\r\n");
    assert_eq!(
      run_cmd(&srv, &mut session, &[b"SET", b"big", &v2]).await.0,
      b"+QUEUED\r\n"
    );
    assert_eq!(
      run_ok(&srv, &mut session, &["EXEC"]).await,
      b"*1\r\n+OK\r\n"
    );
    assert_eq!(
      run_cmd(&srv, &mut session, &[b"GET", b"big"]).await.0,
      bulk(&v2)
    );
    let commit_ts = session_write_ts(&session, org, DatabaseId::new(7));
    assert!(commit_ts > 0);
    let queue = gc_queue_scope(&cluster, &space, org);
    let (_, phys, version, queue_ts) = *queue.first().expect("org GC task");
    assert_eq!(phys, PhysDb::identity(7));
    assert_eq!(queue_ts, commit_ts);
    let stamp = load_stamp(&cluster, &space, org, phys, version).expect("org GC stamp");
    assert_eq!(stamp.state, GC_STAMP_FINALIZED);
    assert_eq!(stamp.commit_ts.get(), commit_ts);
  });
}
