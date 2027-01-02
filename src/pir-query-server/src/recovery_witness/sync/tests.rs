use super::*;
use pir_publication::{AuthorityFence, VerifiedObjects};
use zakura_pir_publisher::recovery_witness::{NoteTree, Pool};

#[tokio::test]
async fn a_new_head_reuses_the_prepared_table_before_first_install() -> Result<(), Error> {
    let dir = tempfile::tempdir()?;
    let config = Config {
        publisher: "https://localhost".into(),
        publisher_ca: None,
        state_dir: dir.path().to_owned(),
        network: None,
        genesis: [1; 32],
        activation_height: 1,
        poll_seconds: 1,
        bootstrap_max_bytes: 1 << 30,
    };
    let mut source = config.source(Pool::Ironwood, false)?;
    let cache = ObjectCache::open(dir.path().join("objects"))?;
    let mut objects = ObjectFetcher::new(&mut source, &cache);
    let mut replica = Recovery {
        _owner: pir_pipeline::service::lock(&config.state_dir)?,
        config,
        served: Arc::new(Served::new(Pool::Ironwood)),
    };
    let save = |data: &[u8]| -> Result<ObjectReference, Error> {
        let reference = ObjectReference::for_bytes(data);
        std::fs::write(cache.object_path(&reference)?, data)?;
        Ok(reference)
    };
    let mut tree = NoteTree::new("Mainnet", Pool::Ironwood)?;
    tree.append(0, &[[7; 32]; 256])?;
    let built = tree.rows().unwrap().build()?;
    let rows = distribution::Rows {
        manifest: built.table().manifest.encode()?,
        data: distribution::RowData::Table(save(&built.table().data)?),
    };
    let publish = |tree: &NoteTree, height: u32, rows| -> Result<Envelope<Recovery>, Error> {
        let hash = [height as u8; 32];
        let bytes = tree.head(Some(&built), height, hash)?.encode("Mainnet")?;
        let inventory = Inventory {
            descriptor: Descriptor {
                block: (height, hash),
                recovery_epoch: 1,
                history_revision: 0,
            },
            network: "Mainnet".into(),
            head: save(&bytes)?,
            rows: Some(rows),
        };
        Ok(Envelope::<Recovery> {
            scope: distribution::scope([1; 32], 1, Pool::Ironwood),
            sequence: height.into(),
            eligible: true,
            fence: AuthorityFence {
                recovery_epoch: 1,
                latest_withdrawal: 0,
            },
            publication: Some(inventory.reference(save(&serde_json::to_vec(&inventory)?)?)),
        })
    };
    let first = publish(&tree, 1, rows.clone())?;
    let PublicationPlan::Candidate {
        candidate,
        required_objects,
        ..
    } = replica.plan(&first, &mut objects).await?
    else {
        panic!("first table is needed")
    };
    let mut verified = VerifiedObjects::default();
    for object in required_objects {
        verified.insert(cache.open_verified(&object)?.unwrap());
    }
    let loaded = replica.load(candidate, verified).await?;
    let prepared = loaded.view.table.clone().unwrap();
    tree.append(256, &[[8; 32]])?;
    let next = publish(&tree, 2, rows.clone())?;
    let loaded = replica.rebind(&next, loaded, &mut objects).await?;
    let (id, block) = replica.revalidate(&next, &loaded)?;
    assert_eq!(block, (2, [2; 32]));
    assert_eq!(id, loaded.view.id);
    assert_eq!(loaded.view.notes, 257);
    assert!(Arc::ptr_eq(&prepared, loaded.view.table.as_ref().unwrap()));
    assert!(
        replica.served.head().is_none(),
        "still needs publisher approval"
    );
    assert_eq!(replica.resumable_view(&loaded, &next), Some(id));
    let mut withdrawn = next.clone();
    withdrawn.eligible = false;
    assert_eq!(replica.resumable_view(&loaded, &withdrawn), None);
    let mut restarted = next.clone();
    restarted.fence.recovery_epoch += 1;
    assert_eq!(replica.resumable_view(&loaded, &restarted), None);
    let mut replaced = next.clone();
    replaced.fence.latest_withdrawal += 1;
    assert_eq!(replica.resumable_view(&loaded, &replaced), None);

    // Even a same-sized replacement with the same group count needs a fresh load.
    let changed = distribution::Rows {
        manifest: rows.manifest,
        data: distribution::RowData::Table(ObjectReference {
            sha256: "ab".repeat(32),
            bytes: built.table().data.len() as u64,
        }),
    };
    let replacement = publish(&tree, 3, changed)?;
    let loaded = replica.rebind(&replacement, loaded, &mut objects).await?;
    assert!(replica.revalidate(&replacement, &loaded).is_err());
    assert_eq!(replica.resumable_view(&loaded, &replacement), None);
    Ok(())
}
