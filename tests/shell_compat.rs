//! Private-bus tests of the real Phone-tab/island contract. No real phone or
//! desktop bus is touched. Fixtures follow KDE Android f6a699d, not Rust types.
use futures::StreamExt;
use rust_connect::{
    app::AppState,
    config::settings::AppSettings,
    dbus::{conversations::Message, DBusService},
    device::{Device, DeviceType},
    plugins::plugin::Plugin,
    protocol::types::Packet,
};
use std::{
    collections::HashMap,
    io::{BufRead, BufReader},
    process::{Child, Command, Stdio},
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use zbus::zvariant::OwnedValue;

struct Bus {
    child: Child,
    address: String,
}
impl Bus {
    fn new() -> Self {
        let mut child = Command::new("dbus-daemon")
            .args(["--session", "--nofork", "--print-address=1"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut address = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut address)
            .unwrap();
        Self {
            child,
            address: address.trim().into(),
        }
    }
    async fn connect(&self, name: Option<&str>) -> zbus::Connection {
        let mut builder = zbus::connection::Builder::address(self.address.as_str()).unwrap();
        if let Some(name) = name {
            builder = builder.name(name).unwrap()
        }
        builder.build().await.unwrap()
    }
}
impl Drop for Bus {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
type NotificationContent = (String, String, Vec<String>);

#[derive(Clone, Default)]
struct Desktop {
    counter: Arc<AtomicU32>,
    seen: Arc<Mutex<Vec<NotificationContent>>>,
    hints: Arc<Mutex<Vec<HashMap<String, OwnedValue>>>>,
    icons: Arc<Mutex<Vec<String>>>,
    gate: Option<Arc<tokio::sync::Semaphore>>,
    entered: Arc<AtomicU32>,
}
#[zbus::interface(name = "org.freedesktop.Notifications")]
impl Desktop {
    #[allow(clippy::too_many_arguments)] // The freedesktop Notify wire signature.
    #[zbus(name = "Notify")]
    async fn notify(
        &self,
        _app: &str,
        replaces: u32,
        icon: &str,
        title: &str,
        body: &str,
        actions: Vec<String>,
        hints: HashMap<String, OwnedValue>,
        _timeout: i32,
    ) -> u32 {
        self.entered.fetch_add(1, Ordering::Relaxed);
        if let Some(gate) = &self.gate {
            gate.acquire().await.unwrap().forget();
        }
        self.hints.lock().unwrap().push(hints);
        self.icons.lock().unwrap().push(icon.into());
        self.seen
            .lock()
            .unwrap()
            .push((title.into(), body.into(), actions));
        if replaces != 0 {
            replaces
        } else {
            self.counter.fetch_add(1, Ordering::Relaxed) + 1
        }
    }
    #[zbus(name = "CloseNotification")]
    fn close(&self, _id: u32) {}
}
async fn until<F, Fut>(mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    tokio::time::timeout(Duration::from_secs(5), async {
        while !condition().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}
async fn state(directory: &std::path::Path) -> Arc<AppState> {
    let settings = AppSettings::new_with_data_dir(directory.into())
        .with_api_keys(vec!["private-bus-test".into()]);
    let app = Arc::new(AppState::new_without_input(settings).unwrap());
    // Never let preloaded fixture packets reach the real desktop bus.
    app.plugins.notification.use_compatibility_desktop(true);
    app.init_plugins().await;
    app.registry
        .add(Device::new(
            "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            "Test phone".into(),
            DeviceType::Phone,
            8,
        ))
        .await
        .unwrap();
    app
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_conversation_signals_and_variants_preserve_android_history() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let connection = bus.connect(Some("org.kde.kdeconnect")).await;
    let service = DBusService::on_connection(
        app.clone(),
        connection,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let proxy = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "org.kde.kdeconnect.device.conversations",
    )
    .await
    .unwrap();
    let mut completed = proxy.receive_signal("conversationLoaded").await.unwrap();
    let mut updated = proxy.receive_signal("conversationUpdated").await.unwrap();
    let body: serde_json::Value = serde_json::from_str(include_str!(
        "fixtures/upstream-wire/sms/android_v2_batch.json"
    ))
    .unwrap();
    for _ in 0..2 {
        app.plugins
            .sms
            .handle_packet(
                "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                Packet::new("kdeconnect.sms.messages".into(), body.clone()),
            )
            .await
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(3), completed.next())
        .await
        .unwrap()
        .unwrap();
    let values: Vec<OwnedValue> = proxy.call("activeConversations", &()).await.unwrap();
    assert_eq!(values.len(), 1);
    let message = Message::try_from(values.into_iter().next().unwrap()).unwrap();
    assert_eq!(message.uid, 75);
    assert_eq!(message.thread, 42);
    assert_eq!(message.attachments[0].mime, "audio/amr");
    assert_eq!(
        app.plugins
            .sms
            .get_thread("phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa", 42)
            .len(),
        2
    );
    let messages = app
        .plugins
        .sms
        .get_thread("phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa", 42);
    assert_eq!(messages[0].uid, Some(74));
    // A read-status update may omit the attachment metadata. The shell must
    // receive the complete original record, rather than a blank media message.
    app.plugins
        .sms
        .handle_packet(
            "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Packet::new(
                "kdeconnect.sms.messages".into(),
                serde_json::json!({"messages":[
                    {"thread_id":42,"_id":75,"read":1}
                ]}),
            ),
        )
        .await
        .unwrap();
    let enriched = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let signal = updated.next().await.unwrap();
            let (value,): (OwnedValue,) = signal.body().deserialize().unwrap();
            let message = Message::try_from(value).unwrap();
            if message.uid == 75 && message.read == 1 {
                break message;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(enriched.body, "A newer message");
    assert_eq!(enriched.date, 1700000002000);
    assert_eq!(enriched.attachments[0].identifier, "voice-note.amr");
    assert_eq!(enriched.addresses[0].address, "+15550000001");
    let failed: Result<(), _> = proxy
        .call(
            "sendWithoutConversation",
            &(Vec::<OwnedValue>::new(), "hello", Vec::<OwnedValue>::new()),
        )
        .await;
    assert!(failed.is_err());
    service.stop().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn android_notification_keys_are_legal_objects_and_reconnects_do_not_duplicate_popups() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let desktop = Desktop::default();
    let seen = desktop.seen.clone();
    let _desktop_bus = zbus::connection::Builder::address(bus.address.as_str())
        .unwrap()
        .name("org.freedesktop.Notifications")
        .unwrap()
        .serve_at("/org/freedesktop/Notifications", desktop)
        .unwrap()
        .build()
        .await
        .unwrap();
    let connection = bus.connect(Some("org.kde.kdeconnect")).await;
    let service = DBusService::on_connection(
        app.clone(),
        connection,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let proxy = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa/notifications",
        "org.kde.kdeconnect.device.notifications",
    )
    .await
    .unwrap();
    let raw = "0|org.thoughtcrime.securesms|42|null|10123";
    let body = serde_json::json!({"id":raw,"appName":"Signal","title":"Sender","text":"Hello <test>","actions":["Mark as read"],"requestReplyId":"reply-handle"});
    app.plugins
        .notification
        .handle_packet(
            "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Packet::new("kdeconnect.notification".into(), body.clone()),
        )
        .await
        .unwrap();
    until(|| async { seen.lock().unwrap().len() == 1 }).await;
    app.plugins
        .notification
        .handle_packet(
            "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Packet::new("kdeconnect.notification".into(), body),
        )
        .await
        .unwrap();
    // A subsequent different notification is the event-loop barrier for dedupe.
    app.plugins
        .notification
        .handle_packet(
            "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Packet::new(
                "kdeconnect.notification".into(),
                serde_json::json!({"id":"second","appName":"Mail","text":"Other"}),
            ),
        )
        .await
        .unwrap();
    until(|| async { seen.lock().unwrap().len() == 2 }).await;
    let keys: Vec<String> = proxy.call("activeNotifications", &()).await.unwrap();
    assert_eq!(keys.len(), 2);
    let key = keys.iter().find(|k| k.starts_with("rc_")).unwrap();
    let item = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        format!("/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa/notifications/{key}"),
        "org.kde.kdeconnect.device.notifications.notification",
    )
    .await
    .unwrap();
    assert_eq!(
        item.get_property::<String>("internalId").await.unwrap(),
        raw
    );
    assert_eq!(
        item.get_property::<String>("replyId").await.unwrap(),
        "reply-handle"
    );
    assert!(seen.lock().unwrap()[0].1.contains("&lt;test&gt;"));
    app.plugins
        .notification
        .handle_packet(
            "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Packet::new(
                "kdeconnect.notification".into(),
                serde_json::json!({"id":raw,"isCancel":true}),
            ),
        )
        .await
        .unwrap();
    until(|| async {
        proxy
            .call::<_, _, Vec<String>>("activeNotifications", &())
            .await
            .unwrap()
            .len()
            == 1
    })
    .await;
    service.stop().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn phone_notification_time_survives_replay_but_identical_new_messages_still_post() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let desktop = Desktop::default();
    let seen = desktop.seen.clone();
    let hints = desktop.hints.clone();
    let desktop_bus = zbus::connection::Builder::address(bus.address.as_str())
        .unwrap()
        .name("org.freedesktop.Notifications")
        .unwrap()
        .serve_at("/org/freedesktop/Notifications", desktop)
        .unwrap()
        .build()
        .await
        .unwrap();
    let connection = bus.connect(Some("org.kde.kdeconnect")).await;
    let service = DBusService::on_connection(
        app.clone(),
        connection,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    for (index, time) in ["1700000000000", "1700000001000"].into_iter().enumerate() {
        app.plugins.notification.handle_packet("phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Packet::new("kdeconnect.notification".into(), serde_json::json!({
                "id":"same-conversation", "appName":"Messages", "title":"Sender", "text":"Same text", "time":time
            }))).await.unwrap();
        until(|| async { seen.lock().unwrap().len() == index + 1 }).await;
        let guard = hints.lock().unwrap();
        assert_eq!(
            i64::try_from(&guard[index]["x-mainstream-phone-time"]).unwrap(),
            time.parse::<i64>().unwrap()
        );
        assert_eq!(
            <&str>::try_from(&guard[index]["x-mainstream-notification-key"]).unwrap(),
            <&str>::try_from(&guard[0]["x-mainstream-notification-key"]).unwrap()
        );
    }
    // A shell restart re-publishes the active phone notification under a new
    // desktop ID. It must retain the phone's timestamp and key.
    drop(desktop_bus);
    let replay = Desktop::default();
    let replay_hints = replay.hints.clone();
    let _restarted = zbus::connection::Builder::address(bus.address.as_str())
        .unwrap()
        .name("org.freedesktop.Notifications")
        .unwrap()
        .serve_at("/org/freedesktop/Notifications", replay)
        .unwrap()
        .build()
        .await
        .unwrap();
    until(|| async {
        app.plugins.notification.handle_packet("phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Packet::new("kdeconnect.notification".into(), serde_json::json!({
                "id":"same-conversation", "appName":"Messages", "title":"Sender", "text":"Same text", "time":"1700000001000", "silent":true
            }))).await.unwrap();
        !replay_hints.lock().unwrap().is_empty()
    }).await;
    assert_eq!(
        i64::try_from(&replay_hints.lock().unwrap()[0]["x-mainstream-phone-time"]).unwrap(),
        1700000001000
    );
    service.stop().await;
}

#[test]
fn storage_roots_and_identifiers_match_the_shells_actual_path_usage() {
    use rust_connect::{
        dbus::files::{directory_roots, local_file},
        plugins::sftp::SftpConnectionInfo,
        utils::compat::component,
    };
    let info = SftpConnectionInfo {
        ip: "127.0.0.1".into(),
        port: 1234,
        user: "phone".into(),
        password: "redacted".into(),
        path: "/storage/emulated/0".into(),
        multi_paths: vec![
            "/storage/emulated/0".into(),
            "/storage/emulated/0/DCIM".into(),
        ],
        path_names: vec!["Storage".into(), "Camera".into()],
    };
    let paths = directory_roots(&info, std::path::Path::new("/home/user/mount"));
    assert!(paths.contains_key("/home/user/mount"));
    assert!(paths.contains_key("/home/user/mount/DCIM"));
    assert!(!paths.contains_key("/home/user/mount/storage/emulated/0"));
    let mut multi = info.clone();
    multi.multi_paths.push("/storage/1234-5678".into());
    let roots = directory_roots(&multi, std::path::Path::new("/home/user/mount"));
    assert!(roots.contains_key("/home/user/mount/emulated/0"));
    assert!(roots.contains_key("/home/user/mount/1234-5678"));
    assert_eq!(
        local_file("file:///home/user/My%20Photo.png")
            .unwrap()
            .to_str()
            .unwrap(),
        "/home/user/My Photo.png"
    );
    assert!(local_file("file://remote/path").is_err());
    for id in [
        "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "phone-1",
        "rc_70686f6e65",
        "0|app|42",
    ] {
        assert!(
            zbus::zvariant::OwnedObjectPath::try_from(format!("/devices/{}", component(id)))
                .is_ok()
        );
    }
    assert_ne!(component("phone-1"), component(&component("phone-1")));
}

async fn pair(app: &AppState, certificate: Vec<u8>) {
    app.pairing_handler
        .receive_pair_request(
            &"phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            Some(chrono::Utc::now().timestamp()),
        )
        .await
        .unwrap();
    app.pairing_handler
        .set_pending_peer_cert(&"phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(), certificate)
        .await;
    app.pairing_handler
        .accept_pairing(&"phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa".into())
        .await
        .unwrap();
}

/// `state` with the test phone paired over a certificate of its own.
async fn paired_state(directory: &std::path::Path) -> Arc<AppState> {
    let app = state(directory).await;
    let phone = tempfile::tempdir().unwrap();
    let (pem, _) = rust_connect::protocol::CertificateManager::new(phone.path().into())
        .generate_certificate(PHONE, "Phone")
        .unwrap();
    pair(
        &app,
        openssl::x509::X509::from_pem(&pem)
            .unwrap()
            .to_der()
            .unwrap(),
    )
    .await;
    app
}

/// What a trusted phone leaves on disk: an MMS attachment, a notification
/// icon and its caller picture.
fn phone_files(app: &AppState, phone: &str) -> [std::path::PathBuf; 3] {
    let attachment = app.plugins.sms.attachment_path(phone, "PART_42").unwrap();
    let icon = app
        .settings
        .data_dir
        .join("notification-icons")
        .join(phone)
        .join("c".repeat(32));
    let picture = rust_connect::plugins::caller_picture_path(&app.settings.data_dir, phone);
    for path in [&attachment, &icon, &picture] {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, b"cached").unwrap();
    }
    [attachment, icon, picture]
}

async fn api_status(app: &Arc<AppState>, method: &str, path: &str) -> axum::http::StatusCode {
    use tower::ServiceExt;
    let request = axum::http::Request::builder()
        .method(method)
        .uri(path)
        .header("X-API-Key", "private-bus-test")
        .body(axum::body::Body::empty())
        .unwrap();
    rust_connect::api::build_router(app.clone())
        .oneshot(request)
        .await
        .unwrap()
        .status()
}

#[tokio::test]
async fn unpairing_without_the_desktop_service_deletes_what_the_phone_left() {
    let temp = tempfile::tempdir().unwrap();
    let app = paired_state(temp.path()).await;
    let files = phone_files(&app, PHONE);
    let unpair = format!("/api/v1/devices/{PHONE}/unpair");
    assert_eq!(
        api_status(&app, "DELETE", &unpair).await,
        axum::http::StatusCode::OK
    );
    assert!(!app.pairing_handler.is_paired(&PHONE.into()).await);
    for file in files {
        assert!(!file.exists(), "{} outlived the unpair", file.display());
    }
}

#[tokio::test]
async fn a_phone_unpairing_us_deletes_what_it_left() {
    // The phone's own pair=false ends in the same call as every other unpair.
    let temp = tempfile::tempdir().unwrap();
    let app = paired_state(temp.path()).await;
    let files = phone_files(&app, PHONE);
    app.pairing_handler.unpair(&PHONE.into()).await.unwrap();
    for file in files {
        assert!(!file.exists(), "{} outlived the unpair", file.display());
    }
}

#[tokio::test]
async fn a_paired_phones_icons_stay_readable_and_an_unpaired_ones_are_not_served() {
    let temp = tempfile::tempdir().unwrap();
    let app = paired_state(temp.path()).await;
    let gone = "b".repeat(32);
    phone_files(&app, PHONE);
    phone_files(&app, &gone);
    let hash = "c".repeat(32);
    let icon = |phone: &str| format!("/api/v1/devices/{phone}/notification-icons/{hash}");
    assert_eq!(
        api_status(&app, "GET", &icon(PHONE)).await,
        axum::http::StatusCode::OK
    );
    assert_eq!(
        api_status(&app, "GET", &icon(&gone)).await,
        axum::http::StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn files_of_phones_no_longer_paired_are_swept_and_a_paired_ones_kept() {
    let temp = tempfile::tempdir().unwrap();
    let app = paired_state(temp.path()).await;
    let kept = phone_files(&app, PHONE);
    let stale = phone_files(&app, &"b".repeat(32));
    let paired = std::collections::HashSet::from([PHONE.to_string()]);
    rust_connect::plugins::forget_files_of_unpaired(&app.plugins, &app.settings.data_dir, &paired)
        .await;
    for file in kept {
        assert!(
            file.exists(),
            "{} belongs to a paired phone",
            file.display()
        );
    }
    for file in stale {
        assert!(!file.exists(), "{} outlived its pairing", file.display());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn contact_photos_are_published_atomically_and_removed_when_revoked() {
    use rust_connect::protocol::CertificateManager;
    use std::os::unix::fs::PermissionsExt;
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let peer_dir = tempfile::tempdir().unwrap();
    let certificates = CertificateManager::new(peer_dir.path().into());
    let (pem, _) = certificates
        .generate_certificate("phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa", "Phone")
        .unwrap();
    pair(
        &app,
        openssl::x509::X509::from_pem(&pem)
            .unwrap()
            .to_der()
            .unwrap(),
    )
    .await;
    let connection = bus.connect(Some("org.kde.kdeconnect")).await;
    let contacts = temp.path().join("contacts");
    let service = DBusService::on_connection(
        app.clone(),
        connection,
        contacts.clone(),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let root = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect",
        "org.kde.kdeconnect.daemon",
    )
    .await
    .unwrap();
    // Pairing authority, even though the discovery record has never connected.
    let devices: Vec<String> = root.call("devices", &(false, true)).await.unwrap();
    assert_eq!(devices, vec!["phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa"]);
    let card = "BEGIN:VCARD\r\nVERSION:3.0\r\nFN:Mom\r\nTEL;TYPE=CELL:+15550000001\r\nPHOTO;ENCODING=b;TYPE=JPEG:YWJj\r\n ZGVm\r\nEND:VCARD\r\n";
    app.plugins
        .contacts
        .handle_packet(
            "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Packet::new(
                "kdeconnect.contacts.response_uids_timestamps".into(),
                serde_json::json!({"uids":["../../contact"],"../../contact":"1"}),
            ),
        )
        .await
        .unwrap();
    assert!(app
        .plugins
        .contacts
        .synchronized_contacts("phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        .is_none());
    app.plugins
        .contacts
        .handle_packet(
            "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Packet::new(
                "kdeconnect.contacts.response_vcards".into(),
                serde_json::json!({"uids":["../../contact"],"../../contact":card}),
            ),
        )
        .await
        .unwrap();
    let folder = contacts.join("kdeconnect-phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    let file = folder.join(format!(
        "rc_{}.vcf",
        rust_connect::plugins::sms::attachment_filename("../../contact")
    ));
    until(|| async { tokio::fs::try_exists(&file).await.unwrap_or(false) }).await;
    assert_eq!(tokio::fs::read_to_string(&file).await.unwrap(), card);
    assert_eq!(
        tokio::fs::metadata(&file)
            .await
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        tokio::fs::metadata(&folder)
            .await
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    app.plugins
        .contacts
        .handle_packet(
            "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Packet::new(
                "kdeconnect.contacts.response_uids_timestamps".into(),
                serde_json::json!({"uids":["../../contact"],"../../contact":"2"}),
            ),
        )
        .await
        .unwrap();
    // A changed card cannot complete synchronization using its OLD photo.
    assert!(app
        .plugins
        .contacts
        .synchronized_contacts("phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        .is_none());
    let updated = card.replace("Mom", "Mother");
    app.plugins
        .contacts
        .handle_packet(
            "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Packet::new(
                "kdeconnect.contacts.response_vcards".into(),
                serde_json::json!({"uids":["../../contact"],"../../contact":updated}),
            ),
        )
        .await
        .unwrap();
    until(|| async {
        tokio::fs::read_to_string(&file)
            .await
            .is_ok_and(|s| s == updated)
    })
    .await;
    app.plugins
        .contacts
        .handle_packet(
            "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Packet::new(
                "kdeconnect.contacts.response_uids_timestamps".into(),
                serde_json::json!({"uids":[]}),
            ),
        )
        .await
        .unwrap();
    until(|| async { !tokio::fs::try_exists(&file).await.unwrap_or(true) }).await;
    app.pairing_handler
        .unpair(&"phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa".into())
        .await
        .unwrap();
    until(|| async { !tokio::fs::try_exists(&folder).await.unwrap_or(true) }).await;
    let devices: Vec<String> = root.call("devices", &(false, true)).await.unwrap();
    assert!(devices.is_empty());
    service.stop().await;
    let dbus = zbus::fdo::DBusProxy::new(&client).await.unwrap();
    assert!(!dbus
        .name_has_owner("org.kde.kdeconnect".try_into().unwrap())
        .await
        .unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_history_batch_keeps_every_message_and_completes() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let proxy = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "org.kde.kdeconnect.device.conversations",
    )
    .await
    .unwrap();
    let mut completed = proxy.receive_signal("conversationLoaded").await.unwrap();
    let messages: Vec<_> = (0..400).rev().map(|id|serde_json::json!({"thread_id":9,"_id":id,"date":1700000000000i64+id,"body":format!("message {id}"),"type":1,"read":0})).collect();
    app.plugins
        .sms
        .handle_packet(
            "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Packet::new(
                "kdeconnect.sms.messages".into(),
                serde_json::json!({"version":2,"messages":messages}),
            ),
        )
        .await
        .unwrap();
    let signal = tokio::time::timeout(Duration::from_secs(10), completed.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(signal.body().deserialize::<(i64, u64)>().unwrap(), (9, 400));
    let stored = app
        .plugins
        .sms
        .get_thread("phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa", 9);
    assert_eq!(stored.len(), 400);
    assert_eq!(stored.first().unwrap().uid, Some(0));
    assert_eq!(stored.last().unwrap().uid, Some(399));
    service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dbus_sends_mms_replies_actions_and_call_mute_over_authenticated_tls() {
    tokio::time::timeout(Duration::from_secs(30), exercise_tls_roundtrip())
        .await
        .expect("D-Bus/TLS round trip must finish");
}

async fn exercise_tls_roundtrip() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let phone = loopback_phone(&app).await;
    let peer = phone.manager.clone();
    let cert = phone.certificates.clone();
    let desktop = Desktop::default();
    let seen = desktop.seen.clone();
    let hints = desktop.hints.clone();
    let desktop_bus = zbus::connection::Builder::address(bus.address.as_str())
        .unwrap()
        .name("org.freedesktop.Notifications")
        .unwrap()
        .serve_at("/org/freedesktop/Notifications", desktop)
        .unwrap()
        .build()
        .await
        .unwrap();
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let conversation = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "org.kde.kdeconnect.device.conversations",
    )
    .await
    .unwrap();
    let file = temp.path().join("voice.m4a");
    tokio::fs::write(&file, b"actual-audio-bytes")
        .await
        .unwrap();
    let address = OwnedValue::try_from(zbus::zvariant::Value::from(
        rust_connect::dbus::conversations::Address {
            address: "+15550000001".into(),
        },
    ))
    .unwrap();
    let path = OwnedValue::from(zbus::zvariant::Str::from(file.to_str().unwrap()));
    conversation
        .call::<_, _, ()>("sendWithoutConversation", &(vec![address], "", vec![path]))
        .await
        .unwrap();
    let packet = peer
        .recv_packet(&"desktopbbbbbbbbbbbbbbbbbbbbbbbbb".into())
        .await
        .unwrap();
    assert_eq!(packet.packet_type, "kdeconnect.sms.request");
    assert_eq!(packet.body["addresses"][0]["address"], "+15550000001");
    assert_eq!(
        STANDARD
            .decode(
                packet.body["attachments"][0]["base64EncodedFile"]
                    .as_str()
                    .unwrap()
            )
            .unwrap(),
        b"actual-audio-bytes"
    );
    // Original MMS data uses a separate, certificate-pinned payload channel.
    let mut received = conversation
        .receive_signal("attachmentReceived")
        .await
        .unwrap();
    let transfer = rust_connect::protocol::payload_transfer::PayloadTransfer::new(
        cert.clone(),
        "desktopbbbbbbbbbbbbbbbbbbbbbbbbb".into(),
    );
    let (mut payload, sent) = transfer
        .send_file(&file, "127.0.0.1".parse().unwrap())
        .await
        .unwrap();
    // Ignore a phone-supplied IP; fetch only from the authenticated main peer.
    payload.ip = Some("203.0.113.99".into());
    let identifier = "../../voice-note.m4a";
    conversation
        .call::<_, _, ()>("requestAttachmentFile", &(12i64, identifier))
        .await
        .unwrap();
    let request = peer
        .recv_packet(&"desktopbbbbbbbbbbbbbbbbbbbbbbbbb".into())
        .await
        .unwrap();
    assert_eq!(request.body["unique_identifier"], identifier);
    app.plugins
        .sms
        .handle_packet(
            "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Packet::new(
                "kdeconnect.sms.attachment_file".into(),
                serde_json::json!({"filename":identifier}),
            )
            .with_payload_size(18)
            .with_payload_transfer_info(serde_json::to_value(payload).unwrap()),
        )
        .await
        .unwrap();
    let signal = tokio::time::timeout(Duration::from_secs(5), received.next())
        .await
        .unwrap()
        .unwrap();
    let (downloaded, original): (String, String) = signal.body().deserialize().unwrap();
    assert_eq!(original, identifier);
    assert_eq!(
        tokio::fs::read(&downloaded).await.unwrap(),
        b"actual-audio-bytes"
    );
    assert!(std::path::Path::new(&downloaded)
        .starts_with(app.settings.data_dir.join("sms-attachments")));
    assert!(!downloaded.contains(".."));
    sent.await.unwrap().unwrap();
    assert_ne!(
        app.plugins.sms.attachment_path("another-phone", identifier),
        app.plugins
            .sms
            .attachment_path("phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa", identifier)
    );
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "fixtures/upstream-wire/sms/android_v2_batch.json"
    ))
    .unwrap();
    app.plugins
        .sms
        .handle_packet(
            "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Packet::new("kdeconnect.sms.messages".into(), fixture),
        )
        .await
        .unwrap();
    conversation
        .call::<_, _, ()>(
            "replyToConversation",
            &(42i64, "reply", Vec::<OwnedValue>::new()),
        )
        .await
        .unwrap();
    let reply = peer
        .recv_packet(&"desktopbbbbbbbbbbbbbbbbbbbbbbbbb".into())
        .await
        .unwrap();
    assert_eq!(reply.body["subID"], 3);
    assert_eq!(reply.body["addresses"][0]["address"], "+15550000001");
    if let Some(bridge) = std::env::var_os("MAINSTREAM_PHONE_BRIDGE") {
        check_python_bridge(&bus, &peer, temp.path(), bridge, &app).await;
    }
    let notification = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa/notifications",
        "org.kde.kdeconnect.device.notifications",
    )
    .await
    .unwrap();
    app.plugins.notification.handle_packet("phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",Packet::new("kdeconnect.notification".into(),serde_json::json!({"id":"0|app|1","appName":"Chat","title":"Sender","text":"Message","actions":["Mark read"],"requestReplyId":"separate-reply-handle"}))).await.unwrap();
    until(|| async { seen.lock().unwrap().len() == 1 }).await;
    notification
        .call::<_, _, ()>("sendReply", &("0|app|1", "hello"))
        .await
        .unwrap();
    assert_eq!(
        peer.recv_packet(&"desktopbbbbbbbbbbbbbbbbbbbbbbbbb".into())
            .await
            .unwrap()
            .body,
        serde_json::json!({"requestReplyId":"separate-reply-handle","message":"hello"})
    );
    notification
        .call::<_, _, ()>("sendAction", &("0|app|1", "Mark read"))
        .await
        .unwrap();
    assert_eq!(
        peer.recv_packet(&"desktopbbbbbbbbbbbbbbbbbbbbbbbbb".into())
            .await
            .unwrap()
            .body,
        serde_json::json!({"key":"0|app|1","action":"Mark read"})
    );
    // Calls publish their notification object before the alert; cancellation must remove it.
    app.plugins.telephony.handle_packet("phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",Packet::new("kdeconnect.telephony".into(),serde_json::json!({"event":"ringing","phoneNumber":"+15550000001","contactName":"Mom"}))).await.unwrap();
    until(|| async { seen.lock().unwrap().len() == 2 }).await;
    assert_eq!(seen.lock().unwrap()[1].2, vec!["Mute Call", "Mute Call"]);
    assert!(hints.lock().unwrap()[1].contains_key("x-kdeconnect-source-device"));
    desktop_bus
        .emit_signal(
            None::<&str>,
            "/org/freedesktop/Notifications",
            "org.freedesktop.Notifications",
            "ActionInvoked",
            &(2u32, "Mute Call"),
        )
        .await
        .unwrap();
    let muted = tokio::time::timeout(
        Duration::from_secs(3),
        peer.recv_packet(&"desktopbbbbbbbbbbbbbbbbbbbbbbbbb".into()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(muted.packet_type, "kdeconnect.telephony.request_mute");
    app.plugins
        .telephony
        .handle_packet(
            "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Packet::new(
                "kdeconnect.telephony".into(),
                serde_json::json!({"event":"ringing","isCancel":"true"}),
            ),
        )
        .await
        .unwrap();
    until(|| async {
        notification
            .call::<_, _, Vec<String>>("activeNotifications", &())
            .await
            .unwrap()
            .len()
            == 1
    })
    .await;
    assert_eq!(seen.lock().unwrap().len(), 2);
    // Only explicit user dismissal propagates back; timeout leaves phone state intact.
    desktop_bus
        .emit_signal(
            None::<&str>,
            "/org/freedesktop/Notifications",
            "org.freedesktop.Notifications",
            "NotificationClosed",
            &(1u32, 1u32),
        )
        .await
        .unwrap();
    assert!(tokio::time::timeout(
        Duration::from_millis(100),
        peer.recv_packet(&"desktopbbbbbbbbbbbbbbbbbbbbbbbbb".into())
    )
    .await
    .is_err());
    // An inline reply typed into the desktop notification goes to the phone.
    desktop_bus
        .emit_signal(
            None::<&str>,
            "/org/freedesktop/Notifications",
            "org.freedesktop.Notifications",
            "NotificationReplied",
            &(1u32, "typed inline"),
        )
        .await
        .unwrap();
    let inline = tokio::time::timeout(
        Duration::from_secs(3),
        peer.recv_packet(&"desktopbbbbbbbbbbbbbbbbbbbbbbbbb".into()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        inline.body,
        serde_json::json!({"requestReplyId":"separate-reply-handle","message":"typed inline"})
    );
    desktop_bus
        .emit_signal(
            None::<&str>,
            "/org/freedesktop/Notifications",
            "org.freedesktop.Notifications",
            "NotificationClosed",
            &(1u32, 2u32),
        )
        .await
        .unwrap();
    let cancel = tokio::time::timeout(
        Duration::from_secs(3),
        peer.recv_packet(&"desktopbbbbbbbbbbbbbbbbbbbbbbbbb".into()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(cancel.body, serde_json::json!({"cancel":"0|app|1"}));
    service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn notification_actions_survive_more_than_a_hundred_active_alerts() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let certificate_dir = tempfile::tempdir().unwrap();
    let certificates =
        rust_connect::protocol::CertificateManager::new(certificate_dir.path().into());
    let (pem, _) = certificates.generate_certificate(PHONE, "Phone").unwrap();
    pair(
        &app,
        openssl::x509::X509::from_pem(&pem)
            .unwrap()
            .to_der()
            .unwrap(),
    )
    .await;
    // Populate before bus startup as well, so service recovery is tested.
    for id in 0..150 {
        app.plugins.notification.handle_packet("phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",Packet::new("kdeconnect.notification".into(),serde_json::json!({"id":format!("0|app|{id}"),"appName":"Chat","text":format!("Alert {id}"),"requestReplyId":format!("reply-{id}"),"silent":true}))).await.unwrap();
    }
    assert_eq!(app.plugins.notification.active_notifications().len(), 150);
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let proxy = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa/notifications",
        "org.kde.kdeconnect.device.notifications",
    )
    .await
    .unwrap();
    until(|| async {
        proxy
            .call::<_, _, Vec<String>>("activeNotifications", &())
            .await
            .unwrap()
            .len()
            == 150
    })
    .await;
    let id = rust_connect::utils::compat::component("0|app|0");
    let item = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        format!("/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa/notifications/{id}"),
        "org.kde.kdeconnect.device.notifications.notification",
    )
    .await
    .unwrap();
    assert_eq!(
        item.get_property::<String>("replyId").await.unwrap(),
        "reply-0"
    );
    service.stop().await;
}

#[test]
fn compatibility_installer_handles_spaces_and_preserves_unrelated_launchers() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().join("a user home");
    let bin = home.join(".local/bin");
    std::fs::create_dir_all(&bin).unwrap();
    let binary = bin.join("rust-connect");
    std::fs::write(&binary, "#!/bin/sh\nprintf '%s\\n' \"$@\"\n").unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
    let install = || {
        Command::new("bash")
            .arg(root.join("packaging/install-shell-compat.sh"))
            .env("HOME", &home)
            .env_remove("XDG_DATA_HOME")
            .output()
            .unwrap()
    };
    assert!(install().status.success());
    let activation = std::fs::read_to_string(
        home.join(".local/share/dbus-1/services/org.kde.kdeconnect.service"),
    )
    .unwrap();
    assert!(activation.contains(&format!("Exec=\"{}\"", binary.display())));
    assert!(install().status.success());
    let launcher = Command::new(bin.join("kdeconnect-app"))
        .arg("--test-argument")
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8(launcher.stdout).unwrap(),
        "app\n--test-argument\n"
    );
    std::fs::write(bin.join("kdeconnectd"), "unrelated executable").unwrap();
    assert!(!install().status.success());
    assert_eq!(
        std::fs::read_to_string(bin.join("kdeconnectd")).unwrap(),
        "unrelated executable"
    );
}

async fn bridge_event(
    output: &mut tokio::io::Lines<tokio::io::BufReader<tokio::process::ChildStdout>>,
    expected: &str,
) -> serde_json::Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let line = output.next_line().await.unwrap().unwrap();
            let event: serde_json::Value = serde_json::from_str(&line).unwrap();
            assert_ne!(event["event"], "error", "{event}");
            // Availability and device snapshots can arrive independently of
            // command responses, including during initial bridge startup.
            if event["event"] == "backend" {
                assert_eq!(event["available"], true, "{event}");
            }
            if event["event"] == expected {
                return event;
            }
        }
    })
    .await
    .unwrap()
}

/// Optional cross-repository check: run the existing Gio bridge unchanged.
async fn check_python_bridge(
    bus: &Bus,
    peer: &rust_connect::protocol::ConnectionManager,
    directory: &std::path::Path,
    script: std::ffi::OsString,
    app: &AppState,
) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    // The loopback TLS fixture does not run the daemon's lifecycle loop.
    // Give the bridge the connected state an actual phone has.
    let mut device = app.registry.get(&PHONE.into()).await.unwrap();
    device.state = rust_connect::device::DeviceState::Connected;
    app.registry.update(device).await.unwrap();
    let mut child = tokio::process::Command::new("python3")
        .arg(script)
        .env("DBUS_SESSION_BUS_ADDRESS", &bus.address)
        .env("HOME", directory)
        .env("XDG_CACHE_HOME", directory.join("cache"))
        .env("XDG_DATA_HOME", directory.join("data"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
    input.write_all(b"{\"cmd\":\"devices\"}\n").await.unwrap();
    let event = bridge_event(&mut output, "devices").await;
    assert_eq!(
        event["devices"][0]["id"],
        "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    );
    assert_eq!(event["devices"][0]["reachable"], true);
    input
        .write_all(b"{\"cmd\":\"conversations\",\"device\":\"phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}\n")
        .await
        .unwrap();
    let event = bridge_event(&mut output, "conversations").await;
    assert_eq!(event["items"][0]["uid"], 75);
    assert_eq!(event["items"][0]["attachments"][0]["mime"], "audio/amr");
    assert_eq!(
        peer.recv_packet(&"desktopbbbbbbbbbbbbbbbbbbbbbbbbb".into())
            .await
            .unwrap()
            .packet_type,
        "kdeconnect.sms.request_conversations"
    );
    input
        .write_all(
            b"{\"cmd\":\"thread\",\"device\":\"phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa\",\"thread\":42}\n",
        )
        .await
        .unwrap();
    let request = peer
        .recv_packet(&"desktopbbbbbbbbbbbbbbbbbbbbbbbbb".into())
        .await
        .unwrap();
    assert_eq!(request.body["threadID"], 42);
    loop {
        let event: serde_json::Value = serde_json::from_str(
            &tokio::time::timeout(Duration::from_secs(5), output.next_line())
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_ne!(event["event"], "error", "{event}");
        if event["event"] == "thread" && event["messages"].as_array().unwrap().len() == 2 {
            assert_eq!(event["messages"][0]["uid"], 74);
            break;
        }
    }
    input.write_all(b"{\"cmd\":\"attachment\",\"device\":\"phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa\",\"part\":77,\"uid\":\"bridge-error\"}\n").await.unwrap();
    let request = peer.recv_packet(&DESKTOP.into()).await.unwrap();
    assert_eq!(request.body["unique_identifier"], "bridge-error");
    app.plugins
        .sms
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.sms.attachment_file".into(),
                serde_json::json!({"filename":"bridge-error"}),
            ),
        )
        .await
        .unwrap();
    loop {
        let event: serde_json::Value = serde_json::from_str(
            &tokio::time::timeout(Duration::from_secs(5), output.next_line())
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        if event["event"] == "error" {
            assert_eq!(event["context"], "attachment");
            assert!(event["message"]
                .as_str()
                .unwrap()
                .contains("attachment size"));
            break;
        }
    }
    child.kill().await.unwrap();
    child.wait().await.unwrap();
}

struct LoopbackPhone {
    manager: Arc<rust_connect::protocol::ConnectionManager>,
    certificates: Arc<rust_connect::protocol::CertificateManager>,
    _directory: tempfile::TempDir,
}
async fn loopback_phone(app: &Arc<AppState>) -> LoopbackPhone {
    use rust_connect::protocol::{CertificateManager, ConnectionManager};
    app.cert_manager
        .ensure_own_certificate("desktopbbbbbbbbbbbbbbbbbbbbbbbbb", "Desktop")
        .unwrap();
    app.connection_manager
        .set_device_identity("desktopbbbbbbbbbbbbbbbbbbbbbbbbb", "Desktop");
    let peer_dir = tempfile::tempdir().unwrap();
    let cert = Arc::new(CertificateManager::new(peer_dir.path().into()));
    cert.init().unwrap();
    cert.ensure_own_certificate("phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa", "Phone")
        .unwrap();
    let peer = Arc::new(ConnectionManager::new(cert.clone()).unwrap());
    peer.set_device_identity("phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa", "Phone");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = peer.clone();
    let accept = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        server
            .accept_test("desktopbbbbbbbbbbbbbbbbbbbbbbbbb".into(), socket)
            .await
            .unwrap();
    });
    app.connection_manager
        .connect(&"phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(), address)
        .await
        .unwrap();
    accept.await.unwrap();
    let certificate = app
        .connection_manager
        .get_peer_certificate(&"phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa".into())
        .await
        .unwrap();
    pair(app, certificate).await;
    cert.store_peer_certificate(
        "desktopbbbbbbbbbbbbbbbbbbbbbbbbb",
        &peer
            .get_peer_certificate(&"desktopbbbbbbbbbbbbbbbbbbbbbbbbb".into())
            .await
            .unwrap(),
    )
    .unwrap();

    LoopbackPhone {
        manager: peer,
        certificates: cert,
        _directory: peer_dir,
    }
}

const PHONE: &str = "phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const DESKTOP: &str = "desktopbbbbbbbbbbbbbbbbbbbbbbbbb";

async fn respond_with_attachment(
    app: &AppState,
    phone: &LoopbackPhone,
    file: &std::path::Path,
    identifier: &str,
    declared_size: u64,
) {
    let transfer = rust_connect::protocol::payload_transfer::PayloadTransfer::new(
        phone.certificates.clone(),
        DESKTOP.into(),
    );
    let (info, sending) = transfer
        .send_file(file, "127.0.0.1".parse().unwrap())
        .await
        .unwrap();
    app.plugins
        .sms
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.sms.attachment_file".into(),
                serde_json::json!({"filename":identifier}),
            )
            .with_payload_size(declared_size)
            .with_payload_transfer_info(serde_json::to_value(info).unwrap()),
        )
        .await
        .unwrap();
    sending.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refreshing_an_attachment_replaces_a_bad_cached_copy() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let bus = Bus::new();
        let temp = tempfile::tempdir().unwrap();
        let app = state(temp.path()).await;
        let phone = loopback_phone(&app).await;
        let _service = DBusService::on_connection(
            app.clone(),
            bus.connect(Some("org.kde.kdeconnect")).await,
            temp.path().join("contacts"),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
        let client = bus.connect(None).await;
        let proxy = zbus::Proxy::new(
            &client,
            "org.kde.kdeconnect",
            "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "org.kde.kdeconnect.device.conversations",
        )
        .await
        .unwrap();
        let cached = app.plugins.sms.attachment_path(PHONE, "clip").unwrap();
        tokio::fs::create_dir_all(cached.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&cached, b"corrupt").await.unwrap();
        let mut received = proxy.receive_signal("attachmentReceived").await.unwrap();
        // The normal request hands back the cached copy without asking the phone.
        proxy
            .call::<_, _, ()>("requestAttachmentFile", &(3i64, "clip"))
            .await
            .unwrap();
        let signal = received.next().await.unwrap();
        let (path, _): (String, String) = signal.body().deserialize().unwrap();
        assert_eq!(tokio::fs::read(&path).await.unwrap(), b"corrupt");
        assert!(tokio::time::timeout(
            Duration::from_millis(80),
            phone.manager.recv_packet(&DESKTOP.into())
        )
        .await
        .is_err());
        // A refresh drops the cached copy and asks the phone again.
        proxy
            .call::<_, _, ()>("refreshAttachmentFile", &(3i64, "clip"))
            .await
            .unwrap();
        let packet = phone.manager.recv_packet(&DESKTOP.into()).await.unwrap();
        assert_eq!(packet.packet_type, "kdeconnect.sms.request_attachment");
        assert_eq!(packet.body["unique_identifier"], "clip");
        assert!(!cached.exists());
        let file = temp.path().join("fresh.bin");
        tokio::fs::write(&file, b"good bytes").await.unwrap();
        respond_with_attachment(&app, &phone, &file, "clip", 10).await;
        let signal = received.next().await.unwrap();
        let (path, identifier): (String, String) = signal.body().deserialize().unwrap();
        assert_eq!(identifier, "clip");
        assert_eq!(tokio::fs::read(&path).await.unwrap(), b"good bytes");
    })
    .await
    .expect("refresh must replace the cached copy");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attachment_bursts_queue_before_requesting_and_failures_can_be_retried() {
    tokio::time::timeout(Duration::from_secs(20), exercise_attachment_queue())
        .await
        .expect("attachment queue must drain");
}
async fn exercise_attachment_queue() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let phone = loopback_phone(&app).await;
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let proxy = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "org.kde.kdeconnect.device.conversations",
    )
    .await
    .unwrap();
    let mut failures = proxy.receive_signal("attachmentFailed").await.unwrap();
    for part in 0..6i64 {
        proxy
            .call::<_, _, ()>("requestAttachmentFile", &(part, format!("file-{part}")))
            .await
            .unwrap();
    }
    // A duplicate request shares one job rather than consuming another slot.
    proxy
        .call::<_, _, ()>("requestAttachmentFile", &(0i64, "file-0"))
        .await
        .unwrap();
    let mut requested = std::collections::VecDeque::new();
    for _ in 0..4 {
        let packet = phone.manager.recv_packet(&DESKTOP.into()).await.unwrap();
        assert_eq!(packet.packet_type, "kdeconnect.sms.request_attachment");
        requested.push_back(
            packet.body["unique_identifier"]
                .as_str()
                .unwrap()
                .to_string(),
        );
    }
    assert!(
        tokio::time::timeout(
            Duration::from_millis(80),
            phone.manager.recv_packet(&DESKTOP.into())
        )
        .await
        .is_err(),
        "queued files must not open phone listeners prematurely"
    );
    assert_eq!(
        app.plugins.sms.attachment_state(PHONE, "file-5").0,
        "queued"
    );
    let file = temp.path().join("attachment.bin");
    tokio::fs::write(&file, b"test bytes").await.unwrap();
    let mut completed = std::collections::HashSet::new();
    for index in 0..6 {
        let identifier = requested.pop_front().unwrap();
        respond_with_attachment(&app, &phone, &file, &identifier, 10).await;
        until(|| async { app.plugins.sms.attachment_state(PHONE, &identifier).0 == "ready" }).await;
        assert!(completed.insert(identifier));
        if index < 2 {
            let packet = phone.manager.recv_packet(&DESKTOP.into()).await.unwrap();
            requested.push_back(
                packet.body["unique_identifier"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            );
        }
    }
    assert_eq!(completed.len(), 6);
    // Truncated originals publish a real error, clean partials, then permit retry.
    proxy
        .call::<_, _, ()>("requestAttachmentFile", &(20i64, "retry"))
        .await
        .unwrap();
    phone.manager.recv_packet(&DESKTOP.into()).await.unwrap();
    respond_with_attachment(&app, &phone, &file, "retry", 20).await;
    let signal = tokio::time::timeout(Duration::from_secs(3), failures.next())
        .await
        .unwrap()
        .unwrap();
    let (identifier, error): (String, String) = signal.body().deserialize().unwrap();
    assert_eq!(identifier, "retry");
    assert!(error.to_lowercase().contains("truncated"));
    assert_eq!(app.plugins.sms.attachment_state(PHONE, "retry").0, "failed");
    assert!(!app
        .plugins
        .sms
        .attachment_path(PHONE, "retry")
        .unwrap()
        .exists());
    proxy
        .call::<_, _, ()>("requestAttachmentFile", &(20i64, "retry"))
        .await
        .unwrap();
    phone.manager.recv_packet(&DESKTOP.into()).await.unwrap();
    respond_with_attachment(&app, &phone, &file, "retry", 10).await;
    until(|| async { app.plugins.sms.attachment_state(PHONE, "retry").0 == "ready" }).await;
    // Pending memory is bounded, and disconnect cancels both active and queued jobs.
    for part in 0..64i64 {
        app.plugins
            .sms
            .request_attachment(PHONE, part, &format!("cancel-{part}"))
            .unwrap();
    }
    assert!(app
        .plugins
        .sms
        .request_attachment(PHONE, 65, "over-capacity")
        .is_err());
    app.plugins.sms.on_disconnected(PHONE).await;
    until(|| async {
        (0..64).all(|i| {
            app.plugins
                .sms
                .attachment_state(PHONE, &format!("cancel-{i}"))
                .0
                == "failed"
        })
    })
    .await;
    service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn older_conversation_requests_use_the_date_cursor_and_return_the_phone_page() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let phone = loopback_phone(&app).await;
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let proxy = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "org.kde.kdeconnect.device.conversations",
    )
    .await
    .unwrap();

    let fetch = async {
        proxy
            .call::<_, _, Vec<OwnedValue>>("requestOlderConversation", &(42i64, 1000i64, 100i32))
            .await
            .unwrap()
    };
    let reply =
        async {
            let packet = phone.manager.recv_packet(&DESKTOP.into()).await.unwrap();
            assert_eq!(packet.packet_type, "kdeconnect.sms.request_conversation");
            assert_eq!(
                packet.body,
                serde_json::json!({"threadID":42,"rangeStartTimestamp":1000,"numberToRequest":100})
            );
            app.plugins.sms.handle_packet(
            PHONE,
            Packet::new("kdeconnect.sms.messages".into(), serde_json::json!({"messages":[
                {"thread_id":42,"_id":3,"date":900,"body":"late reply to a different page"}
            ]})),
        ).await.unwrap();
            app.plugins
                .sms
                .handle_packet(
                    PHONE,
                    Packet::new(
                        "kdeconnect.sms.messages".into(),
                        serde_json::json!({"messages":[
                            {"thread_id":42,"_id":5,"date":1000,"body":"conversation list replay"}
                        ]}),
                    ),
                )
                .await
                .unwrap();
            app.plugins.sms.handle_packet(
            PHONE,
            Packet::new("kdeconnect.sms.messages".into(), serde_json::json!({"messages":[
                {"thread_id":42,"_id":5,"date":1000,"body":"already loaded"},
                {"thread_id":42,"_id":7,"date":1100,"body":"refresh of the newest messages"}
            ]})),
        ).await.unwrap();
            tokio::time::sleep(Duration::from_secs(6)).await;
            app.plugins
                .sms
                .handle_packet(
                    PHONE,
                    Packet::new(
                        "kdeconnect.sms.messages".into(),
                        serde_json::json!({"messages":[
                            {"thread_id":42,"_id":4,"date":999,"body":"older"},
                            {"thread_id":42,"_id":5,"date":1000,"body":"already loaded"},
                            {"thread_id":43,"_id":6,"date":998,"body":"other thread"}
                        ]}),
                    ),
                )
                .await
                .unwrap();
        };
    let (page, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(fetch, reply)
    })
    .await
    .unwrap();
    assert_eq!(page.len(), 2);
    let ids: Vec<_> = page
        .into_iter()
        .map(|value| Message::try_from(value).unwrap().uid)
        .collect();
    assert_eq!(ids, vec![4, 5]);
    service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_oldest_message_alone_ends_the_history_without_the_full_wait() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let phone = loopback_phone(&app).await;
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let proxy = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "org.kde.kdeconnect.device.conversations",
    )
    .await
    .unwrap();

    app.plugins
        .sms
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.sms.messages".into(),
                serde_json::json!({"messages":[{"thread_id":42,"_id":6,"date":1100,"body":"newer"}]}),
            ),
        )
        .await
        .unwrap();

    let fetch = async {
        proxy
            .call::<_, _, Vec<OwnedValue>>("requestOlderConversation", &(42i64, 1000i64, 100i32))
            .await
            .unwrap()
    };
    let reply = async {
        phone.manager.recv_packet(&DESKTOP.into()).await.unwrap();
        app.plugins.sms.handle_packet(
            PHONE,
            Packet::new("kdeconnect.sms.messages".into(), serde_json::json!({"messages":[
                {"thread_id":42,"_id":5,"date":1000,"body":"first message of the conversation"}
            ]})),
        ).await.unwrap();
    };
    let (page, ()) =
        tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(fetch, reply) })
            .await
            .unwrap();
    let ids: Vec<_> = page
        .into_iter()
        .map(|value| Message::try_from(value).unwrap().uid)
        .collect();
    assert_eq!(ids, vec![5]);
    service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overflowed_message_ids_report_errors_and_do_not_stop_other_threads() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let proxy = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "org.kde.kdeconnect.device.conversations",
    )
    .await
    .unwrap();
    let mut errors = proxy.receive_signal("conversationError").await.unwrap();
    let mut updated = proxy.receive_signal("conversationUpdated").await.unwrap();
    let mut created = proxy.receive_signal("conversationCreated").await.unwrap();
    app.plugins
        .sms
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.sms.messages".into(),
                serde_json::json!({"messages":[
                    {"thread_id":42,"_id":i32::MAX as i64+1,"date":100,"body":"too large"},
                    {"thread_id":43,"_id":9,"date":101,"body":"valid"}
                ]}),
            ),
        )
        .await
        .unwrap();
    let error = tokio::time::timeout(Duration::from_secs(3), errors.next())
        .await
        .unwrap()
        .unwrap();
    assert!(error
        .body()
        .deserialize::<(i64, String)>()
        .unwrap()
        .1
        .contains("32-bit"));
    let valid=tokio::time::timeout(Duration::from_secs(3),async {
        tokio::select! { message=updated.next()=>message.unwrap(), message=created.next()=>message.unwrap() }
    }).await.unwrap();
    let (value,): (OwnedValue,) = valid.body().deserialize().unwrap();
    assert_eq!(Message::try_from(value).unwrap().uid, 9);
    // The list still carries every other thread.
    let active: Vec<OwnedValue> = proxy.call("activeConversations", &()).await.unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(Message::try_from(active[0].clone()).unwrap().uid, 9);
    assert!(proxy
        .call::<_, _, ()>("requestConversation", &(42i64, 0i32, 50i32))
        .await
        .is_err());
    assert_eq!(
        app.plugins.sms.get_thread(PHONE, 42)[0].uid,
        Some(i32::MAX as i64 + 1)
    );
    service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn broadcast_backlog_recovers_threads_cancellations_battery_and_attachment_errors() {
    tokio::time::timeout(Duration::from_secs(15), exercise_backlog_recovery())
        .await
        .expect("all missed state must recover");
}
async fn exercise_backlog_recovery() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let phone = loopback_phone(&app).await;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let desktop = Desktop {
        gate: Some(gate.clone()),
        ..Default::default()
    };
    let entered = desktop.entered.clone();
    let seen = desktop.seen.clone();
    let _desktop_bus = zbus::connection::Builder::address(bus.address.as_str())
        .unwrap()
        .name("org.freedesktop.Notifications")
        .unwrap()
        .serve_at("/org/freedesktop/Notifications", desktop)
        .unwrap()
        .build()
        .await
        .unwrap();
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let proxy = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "org.kde.kdeconnect.device.conversations",
    )
    .await
    .unwrap();
    proxy
        .call::<_, _, ()>("requestConversation", &(42i64, 0i32, 50i32))
        .await
        .unwrap();
    phone.manager.recv_packet(&DESKTOP.into()).await.unwrap();
    let mut updated = proxy.receive_signal("conversationUpdated").await.unwrap();
    let mut created = proxy.receive_signal("conversationCreated").await.unwrap();
    let mut loaded = proxy.receive_signal("conversationLoaded").await.unwrap();
    let mut failed = proxy.receive_signal("attachmentFailed").await.unwrap();
    let telephony = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa/telephony",
        "org.kde.kdeconnect.device.telephony",
    )
    .await
    .unwrap();
    let mut calls = telephony.receive_signal("callReceived").await.unwrap();
    let battery = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa/battery",
        "org.kde.kdeconnect.device.battery",
    )
    .await
    .unwrap();
    let mut refreshed = battery.receive_signal("refreshed").await.unwrap();
    app.plugins
        .notification
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.notification".into(),
                serde_json::json!({"id":"blocked","appName":"Test","text":"hold event forwarder"}),
            ),
        )
        .await
        .unwrap();
    until(|| async { entered.load(Ordering::Relaxed) > 0 }).await;
    app.plugins
        .sms
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.sms.messages".into(),
                serde_json::json!({"messages":[
                    {"thread_id":42,"_id":1,"date":100,"body":"one"},
                    {"thread_id":42,"_id":2,"date":101,"body":"two"},
                    {"thread_id":42,"_id":3,"date":102,"body":"three"}
                ]}),
            ),
        )
        .await
        .unwrap();
    for cancel in [false, true] {
        app.plugins.telephony.handle_packet(PHONE,Packet::new("kdeconnect.telephony".into(),serde_json::json!({"event":"ringing","contactName":"Mom","phoneNumber":"+15550000001","isCancel":cancel}))).await.unwrap();
    }
    app.plugins
        .battery
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.battery".into(),
                serde_json::json!({"currentCharge":55,"isCharging":true,"thresholdEvent":0}),
            ),
        )
        .await
        .unwrap();
    app.plugins
        .sms
        .request_attachment(PHONE, 1, "lost-error")
        .unwrap();
    phone.manager.recv_packet(&DESKTOP.into()).await.unwrap();
    app.plugins
        .sms
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.sms.attachment_file".into(),
                serde_json::json!({"filename":"lost-error"}),
            ),
        )
        .await
        .unwrap();
    until(|| async { app.plugins.sms.attachment_state(PHONE, "lost-error").0 == "failed" }).await;
    for _ in 0..400 {
        app.plugin_events
            .broadcast(rust_connect::plugins::PluginEvent::ClipboardUpdate {
                device_id: PHONE.into(),
                content: String::new(),
            });
    }
    gate.add_permits(1);
    let signal = tokio::time::timeout(Duration::from_secs(4), loaded.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(signal.body().deserialize::<(i64, u64)>().unwrap(), (42, 3));
    let mut identities = std::collections::HashSet::new();
    while identities.len() < 3 {
        let message = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::select! { message=updated.next()=>message.unwrap(), message=created.next()=>message.unwrap() }
        }).await.unwrap();
        let (value,): (OwnedValue,) = message.body().deserialize().unwrap();
        identities.insert(Message::try_from(value).unwrap().uid);
    }
    let call = tokio::time::timeout(Duration::from_secs(3), calls.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        call.body()
            .deserialize::<(String, String, String)>()
            .unwrap()
            .2,
        "Mom"
    );
    let error = tokio::time::timeout(Duration::from_secs(3), failed.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        error.body().deserialize::<(String, String)>().unwrap().0,
        "lost-error"
    );
    let charge = tokio::time::timeout(Duration::from_secs(3), refreshed.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        charge.body().deserialize::<(bool, i32)>().unwrap(),
        (true, 55)
    );
    let notifications = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa/notifications",
        "org.kde.kdeconnect.device.notifications",
    )
    .await
    .unwrap();
    let active: Vec<String> = notifications
        .call("activeNotifications", &())
        .await
        .unwrap();
    assert_eq!(active, vec!["blocked"]);
    assert_eq!(
        seen.lock().unwrap().len(),
        1,
        "an ended call must not ring again during recovery"
    );
    service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn notification_icons_follow_exact_updates_and_late_cache_availability() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().join("data with # and %");
    let app = state(&data).await;
    let desktop = Desktop::default();
    let seen = desktop.seen.clone();
    let hints = desktop.hints.clone();
    let icons = desktop.icons.clone();
    let _desktop_bus = zbus::connection::Builder::address(bus.address.as_str())
        .unwrap()
        .name("org.freedesktop.Notifications")
        .unwrap()
        .serve_at("/org/freedesktop/Notifications", desktop)
        .unwrap()
        .build()
        .await
        .unwrap();
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let cache = data.join("notification-icons").join(PHONE);
    std::fs::create_dir_all(&cache).unwrap();
    let hash_a = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let hash_b = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    for hash in [hash_a, hash_b] {
        std::fs::write(cache.join(hash), b"fixture icon bytes").unwrap();
    }
    let send = |id: &str, name: &str, hash: Option<&str>| {
        let packet = Packet::new(
            "kdeconnect.notification".into(),
            serde_json::json!({
                "id":id,"appName":name,"title":"Steam sale in a Gmail subject","text":"Fixture only","payloadHash":hash
            }),
        );
        let plugin = app.clone();
        async move {
            plugin
                .plugins
                .notification
                .handle_packet(PHONE, packet)
                .await
                .unwrap();
        }
    };
    // Body artwork stays separate from the header app icon for each notification.
    send("mail", "Gmail", Some(hash_a)).await;
    until(|| async { seen.lock().unwrap().len() == 1 }).await;
    send("game", "Steam", Some(hash_b)).await;
    until(|| async { seen.lock().unwrap().len() == 2 }).await;
    for (index, hash) in [hash_a, hash_b].into_iter().enumerate() {
        let expected = rust_connect::utils::compat::file_uri(&cache.join(hash));
        assert_eq!(icons.lock().unwrap()[index], "");
        let guard = hints.lock().unwrap();
        assert_eq!(
            <&str>::try_from(&guard[index]["image-path"]).unwrap(),
            expected
        );
        assert_eq!(
            <&str>::try_from(&guard[index]["x-mainstream-image-role"]).unwrap(),
            "notification-image"
        );
        assert_eq!(
            <&str>::try_from(&guard[index]["x-mainstream-icon-hash"]).unwrap(),
            hash
        );
        assert!(expected.contains("%23") && expected.contains("%25") && expected.contains("%20"));
    }
    // A replacement with a different icon must publish despite identical text.
    send("mail", "Gmail", Some(hash_b)).await;
    until(|| async { seen.lock().unwrap().len() == 3 }).await;
    {
        let guard = icons.lock().unwrap();
        assert_eq!(guard[2], guard[1]);
    }
    {
        let guard = hints.lock().unwrap();
        assert_eq!(
            <&str>::try_from(&guard[2]["image-path"]).unwrap(),
            rust_connect::utils::compat::file_uri(&cache.join(hash_b))
        );
        let first_key = <&str>::try_from(&guard[0]["x-mainstream-notification-key"]).unwrap();
        assert_ne!(
            first_key,
            <&str>::try_from(&guard[1]["x-mainstream-notification-key"]).unwrap()
        );
        assert_eq!(
            first_key,
            <&str>::try_from(&guard[2]["x-mainstream-notification-key"]).unwrap()
        );
    }
    // Explicitly missing artwork clears the previous icon, rather than inheriting it.
    send("mail", "Gmail", None).await;
    until(|| async { seen.lock().unwrap().len() == 4 }).await;
    assert_eq!(icons.lock().unwrap()[3], "");
    assert!(!hints.lock().unwrap()[3].contains_key("image-path"));
    let late = "cccccccccccccccccccccccccccccccc";
    send("mail", "Gmail", Some(late)).await;
    until(|| async { seen.lock().unwrap().len() == 5 }).await;
    assert_eq!(icons.lock().unwrap()[4], "");
    {
        let guard = hints.lock().unwrap();
        assert!(!guard[4].contains_key("image-path"));
        assert_eq!(
            <&str>::try_from(&guard[4]["x-mainstream-icon-hash"]).unwrap(),
            late
        );
    }
    std::fs::write(cache.join(late), b"late fixture icon").unwrap();
    send("mail", "Gmail", Some(late)).await;
    until(|| async { seen.lock().unwrap().len() == 6 }).await;
    assert_eq!(icons.lock().unwrap()[5], "");
    assert_eq!(
        <&str>::try_from(&hints.lock().unwrap()[5]["image-path"]).unwrap(),
        rust_connect::utils::compat::file_uri(&cache.join(late))
    );
    // A disconnect keeps the icons the shell still shows; revoking deletes them.
    app.plugins.notification.on_disconnected(PHONE).await;
    assert!(cache.join(late).exists());
    app.broadcaster
        .broadcast(rust_connect::device::DeviceEvent::Unpaired {
            device_id: PHONE.into(),
        });
    until(|| async { !cache.exists() }).await;
    service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn notifications_dismissed_while_the_phone_was_away_close_after_it_reconnects() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let _phone = loopback_phone(&app).await;
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let proxy = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa/notifications",
        "org.kde.kdeconnect.device.notifications",
    )
    .await
    .unwrap();
    let post = |id: &str| {
        Packet::new(
            "kdeconnect.notification".into(),
            serde_json::json!({"id":id,"appName":"Mail","text":id}),
        )
    };
    let active = || async {
        proxy
            .call::<_, _, Vec<String>>("activeNotifications", &())
            .await
            .unwrap()
            .len()
    };
    for id in ["kept", "dismissed"] {
        app.plugins
            .notification
            .handle_packet(PHONE, post(id))
            .await
            .unwrap();
    }
    until(|| async { active().await == 2 }).await;
    // Back online, the phone sends again only what it still shows, as silent.
    app.plugins.notification.on_disconnected(PHONE).await;
    app.broadcaster
        .broadcast(rust_connect::device::DeviceEvent::StateChanged {
            device_id: PHONE.into(),
            old_state: rust_connect::device::DeviceState::Disconnected,
            new_state: rust_connect::device::DeviceState::Connected,
        });
    app.plugins
        .notification
        .handle_packet(PHONE, resent("kept"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while active().await != 1 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    service.stop().await;
}

/// The phone's notifications sent again on reconnect, marked silent as Android marks them.
fn resent(id: &str) -> Packet {
    Packet::new(
        "kdeconnect.notification".into(),
        serde_json::json!({"id":id,"appName":"Mail","text":id,"silent":true}),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_phone_that_resends_its_notifications_late_does_not_lose_them() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let _phone = loopback_phone(&app).await;
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let proxy = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa/notifications",
        "org.kde.kdeconnect.device.notifications",
    )
    .await
    .unwrap();
    let post = |id: &str| {
        Packet::new(
            "kdeconnect.notification".into(),
            serde_json::json!({"id":id,"appName":"Mail","text":id}),
        )
    };
    let active = || async {
        proxy
            .call::<_, _, Vec<String>>("activeNotifications", &())
            .await
            .unwrap()
            .len()
    };
    for id in ["kept", "dismissed"] {
        app.plugins
            .notification
            .handle_packet(PHONE, post(id))
            .await
            .unwrap();
    }
    until(|| async { active().await == 2 }).await;
    app.plugins.notification.on_disconnected(PHONE).await;
    app.broadcaster
        .broadcast(rust_connect::device::DeviceEvent::StateChanged {
            device_id: PHONE.into(),
            old_state: rust_connect::device::DeviceState::Disconnected,
            new_state: rust_connect::device::DeviceState::Connected,
        });
    // A new notification first, then a long silence while the phone syncs
    // other things: neither starts the count that closes what was not resent.
    app.plugins
        .notification
        .handle_packet(PHONE, post("new"))
        .await
        .unwrap();
    until(|| async { active().await == 3 }).await;
    tokio::time::sleep(Duration::from_secs(12)).await;
    assert_eq!(
        active().await,
        3,
        "nothing may close before the phone resends"
    );
    app.plugins
        .notification
        .handle_packet(PHONE, resent("kept"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while active().await != 2 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the one the late resend left out closes");
    service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reconnect_burst_does_not_report_conversations_as_removed() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let proxy = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "org.kde.kdeconnect.device.conversations",
    )
    .await
    .unwrap();
    let mut removed = proxy.receive_signal("conversationRemoved").await.unwrap();
    let mut resets = proxy.receive_signal("conversationListReset").await.unwrap();
    let mut loaded = proxy.receive_signal("conversationLoaded").await.unwrap();
    let batch = |thread: i64| {
        Packet::new(
            "kdeconnect.sms.messages".into(),
            serde_json::json!({"messages":[{"thread_id":thread,"_id":thread,"date":100 + thread,"body":"hello"}]}),
        )
    };
    // Android sends a conversation list one conversation per packet.
    for thread in 1..=3 {
        app.plugins
            .sms
            .handle_packet(PHONE, batch(thread))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), loaded.next())
            .await
            .unwrap()
            .unwrap();
    }
    app.plugins.sms.begin_conversation_refresh(PHONE);
    tokio::time::timeout(Duration::from_secs(3), resets.next())
        .await
        .unwrap()
        .unwrap();
    let active: Vec<zbus::zvariant::OwnedValue> =
        proxy.call("activeConversations", &()).await.unwrap();
    assert_eq!(
        active.len(),
        3,
        "a refresh keeps the last list while replies arrive"
    );
    assert_eq!(app.plugins.sms.get_thread(PHONE, 1).len(), 1);
    app.plugins
        .sms
        .handle_packet(PHONE, batch(2))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), loaded.next())
        .await
        .unwrap()
        .unwrap();
    let active: Vec<zbus::zvariant::OwnedValue> =
        proxy.call("activeConversations", &()).await.unwrap();
    assert_eq!(active.len(), 3);
    // A reconnect retains the phone's threads while the first packet back holds one.
    app.plugins.sms.on_disconnected(PHONE).await;
    app.plugins
        .sms
        .handle_packet(PHONE, batch(2))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), loaded.next())
        .await
        .unwrap()
        .unwrap();
    // A new text in the one thread back so far is no sign the others are gone.
    app.plugins
        .sms
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.sms.messages".into(),
                serde_json::json!({"messages":[{"thread_id":2,"_id":200,"date":500,"body":"live"}]}),
            ),
        )
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), removed.next())
            .await
            .is_err(),
        "threads that have not arrived again yet must not be reported removed"
    );
    service.stop().await;
}

#[tokio::test]
async fn cached_attachments_keep_readable_names_and_old_copies_are_still_found() {
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let sms = &app.plugins.sms;
    sms.handle_packet(
        PHONE,
        Packet::new(
            "kdeconnect.sms.messages".into(),
            serde_json::json!({"messages":[{"thread_id":7,"_id":1,"date":1,"body":"","attachments":[
                {"part_id":5,"mime_type":"image/jpeg","unique_identifier":"PART_1700000000000","encoded_thumbnail":""}
            ]}]}),
        ),
    )
    .await
    .unwrap();
    let path = sms.attachment_path(PHONE, "PART_1700000000000").unwrap();
    assert_eq!(path.file_name().unwrap(), "PART_1700000000000.jpg");
    // Identifiers that read the same still get their own copies.
    let lookalike = sms
        .attachment_path(PHONE, "PART_1700000000000.jpg")
        .unwrap();
    assert_eq!(lookalike.file_name(), path.file_name());
    assert_ne!(lookalike, path);
    let slot = path.parent().unwrap();
    let directory = slot.parent().unwrap();
    std::fs::create_dir_all(slot).unwrap();
    // Copies cached under the old digest names are still served.
    let legacy = directory.join(rust_connect::plugins::sms::attachment_filename("PART_old"));
    std::fs::write(&legacy, b"old").unwrap();
    assert_eq!(sms.attachment_path(PHONE, "PART_old").unwrap(), legacy);
    // A copy cached with its extension is still found after a reconnect.
    std::fs::write(&path, b"new").unwrap();
    sms.on_disconnected(PHONE).await;
    assert_eq!(
        sms.attachment_path(PHONE, "PART_1700000000000").unwrap(),
        path
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_accept_clears_the_request_for_caching_clients() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let _phone = loopback_phone(&app).await;
    app.pairing_handler.unpair(&PHONE.into()).await.unwrap();
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let device: zbus::Proxy = zbus::proxy::Builder::new(&client)
        .destination("org.kde.kdeconnect")
        .unwrap()
        .path("/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        .unwrap()
        .interface("org.kde.kdeconnect.device")
        .unwrap()
        .cache_properties(zbus::proxy::CacheProperties::Yes)
        .build()
        .await
        .unwrap();
    let certificate = app
        .connection_manager
        .get_peer_certificate(&PHONE.into())
        .await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    app.pairing_handler
        .receive_pair_request_with_cert(&PHONE.into(), Some(now), certificate)
        .await
        .unwrap();
    app.broadcaster
        .broadcast(rust_connect::device::DeviceEvent::PairRequested {
            device_id: PHONE.into(),
            device_name: "Phone".into(),
        });
    until(|| async { device.get_property::<i32>("pairState").await.unwrap() == 2 }).await;
    // The phone vanishes while the user considers its request.
    let generation = app
        .connection_manager
        .get_generation(&PHONE.into())
        .await
        .unwrap();
    app.connection_manager
        .disconnect(&PHONE.into(), generation)
        .await
        .unwrap();
    assert!(device.call::<_, _, ()>("acceptPairing", &()).await.is_err());
    tokio::time::timeout(Duration::from_secs(3), async {
        while device.get_property::<i32>("pairState").await.unwrap() != 0
            || device
                .get_property::<bool>("isPairRequestedByPeer")
                .await
                .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("caching clients still show the withdrawn request");
    service.stop().await;
}

async fn next_pair_state(states: &mut zbus::proxy::SignalStream<'_>) -> i32 {
    let signal = tokio::time::timeout(Duration::from_secs(3), states.next())
        .await
        .unwrap()
        .unwrap();
    signal.body().deserialize::<(i32,)>().unwrap().0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_phone_asking_to_pair_can_be_accepted_or_declined_over_dbus() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let bus = Bus::new();
        let temp = tempfile::tempdir().unwrap();
        let app = state(temp.path()).await;
        let phone = loopback_phone(&app).await;
        let _service = DBusService::on_connection(
            app.clone(),
            bus.connect(Some("org.kde.kdeconnect")).await,
            temp.path().join("contacts"),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
        let client = bus.connect(None).await;
        // Uncached, so each read sees the daemon's current answer.
        let device: zbus::Proxy = zbus::proxy::Builder::new(&client)
            .destination("org.kde.kdeconnect")
            .unwrap()
            .path("/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            .unwrap()
            .interface("org.kde.kdeconnect.device")
            .unwrap()
            .cache_properties(zbus::proxy::CacheProperties::No)
            .build()
            .await
            .unwrap();
        // Cached, as most clients are, so it relies on PropertiesChanged.
        let cached: zbus::Proxy = zbus::proxy::Builder::new(&client)
            .destination("org.kde.kdeconnect")
            .unwrap()
            .path("/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            .unwrap()
            .interface("org.kde.kdeconnect.device")
            .unwrap()
            .build()
            .await
            .unwrap();
        let mut requested = cached
            .receive_property_changed::<bool>("isPairRequestedByPeer")
            .await;
        let mut states = device.receive_signal("pairStateChanged").await.unwrap();
        let ask = || async {
            let certificate = app
                .connection_manager
                .get_peer_certificate(&PHONE.into())
                .await;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64;
            app.pairing_handler
                .receive_pair_request_with_cert(&PHONE.into(), Some(now), certificate)
                .await
                .unwrap();
            app.broadcaster
                .broadcast(rust_connect::device::DeviceEvent::PairRequested {
                    device_id: PHONE.into(),
                    device_name: "Phone".into(),
                });
        };
        app.pairing_handler.unpair(&PHONE.into()).await.unwrap();
        while next_pair_state(&mut states).await != 0 {}

        // A request from the phone is visible with the code both screens show.
        ask().await;
        assert_eq!(next_pair_state(&mut states).await, 2);
        assert_eq!(device.get_property::<i32>("pairState").await.unwrap(), 2);
        assert!(device
            .get_property::<bool>("isPairRequestedByPeer")
            .await
            .unwrap());
        let key = device
            .get_property::<String>("verificationKey")
            .await
            .unwrap();
        assert_eq!(key.len(), 8, "verification key {key:?}");
        tokio::time::timeout(Duration::from_secs(3), async {
            while let Some(change) = requested.next().await {
                if change.get().await.unwrap() {
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(
            cached
                .cached_property::<String>("verificationKey")
                .unwrap()
                .unwrap(),
            key
        );
        device.call::<_, _, ()>("acceptPairing", &()).await.unwrap();
        let answer = phone.manager.recv_packet(&DESKTOP.into()).await.unwrap();
        assert_eq!(answer.packet_type, "kdeconnect.pair");
        assert_eq!(answer.body["pair"], true);
        assert!(device.get_property::<bool>("isPaired").await.unwrap());
        assert_eq!(next_pair_state(&mut states).await, 3);

        // Declining a later request tells the phone no and clears it.
        app.pairing_handler.unpair(&PHONE.into()).await.unwrap();
        while next_pair_state(&mut states).await != 0 {}
        ask().await;
        assert_eq!(next_pair_state(&mut states).await, 2);
        device.call::<_, _, ()>("cancelPairing", &()).await.unwrap();
        loop {
            let packet = phone.manager.recv_packet(&DESKTOP.into()).await.unwrap();
            if packet.packet_type == "kdeconnect.pair" {
                assert_eq!(packet.body["pair"], false);
                break;
            }
        }
        assert_eq!(next_pair_state(&mut states).await, 0);
        assert!(!device
            .get_property::<bool>("isPairRequestedByPeer")
            .await
            .unwrap());
        assert!(device.call::<_, _, ()>("acceptPairing", &()).await.is_err());

        // Pairing started here asks the phone and shows as requested.
        device.call::<_, _, ()>("requestPair", &()).await.unwrap();
        loop {
            let packet = phone.manager.recv_packet(&DESKTOP.into()).await.unwrap();
            if packet.packet_type == "kdeconnect.pair" {
                assert_eq!(packet.body["pair"], true);
                break;
            }
        }
        assert_eq!(next_pair_state(&mut states).await, 1);
        device.call::<_, _, ()>("cancelPairing", &()).await.unwrap();
        loop {
            let packet = phone.manager.recv_packet(&DESKTOP.into()).await.unwrap();
            if packet.packet_type == "kdeconnect.pair" {
                assert_eq!(packet.body["pair"], false);
                break;
            }
        }
        assert_eq!(next_pair_state(&mut states).await, 0);

        // The Mainstream shell's bridge reports the request and answers it.
        if let Some(script) = std::env::var_os("MAINSTREAM_PHONE_BRIDGE") {
            use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
            ask().await;
            assert_eq!(next_pair_state(&mut states).await, 2);
            let mut child = tokio::process::Command::new("python3")
                .arg(script)
                .env("DBUS_SESSION_BUS_ADDRESS", &bus.address)
                .env("HOME", temp.path())
                .env("XDG_CACHE_HOME", temp.path().join("cache"))
                .env("XDG_DATA_HOME", temp.path().join("data"))
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let mut input = child.stdin.take().unwrap();
            let mut output = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
            input.write_all(b"{\"cmd\":\"devices\"}\n").await.unwrap();
            let event = bridge_event(&mut output, "pairRequests").await;
            assert_eq!(event["requests"][0]["id"], PHONE);
            assert_eq!(event["requests"][0]["key"].as_str().unwrap().len(), 8);
            input
                .write_all(b"{\"cmd\":\"acceptPairing\",\"device\":\"phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}\n")
                .await
                .unwrap();
            loop {
                let packet = phone.manager.recv_packet(&DESKTOP.into()).await.unwrap();
                if packet.packet_type == "kdeconnect.pair" {
                    assert_eq!(packet.body["pair"], true);
                    break;
                }
            }
            let event = bridge_event(&mut output, "pairRequests").await;
            assert!(event["requests"].as_array().unwrap().is_empty());
            app.pairing_handler.unpair(&PHONE.into()).await.unwrap();
            while next_pair_state(&mut states).await != 0 {}
        }

        // An accept that cannot reach the phone withdraws the request.
        ask().await;
        assert_eq!(next_pair_state(&mut states).await, 2);
        let generation = app
            .connection_manager
            .get_generation(&PHONE.into())
            .await
            .unwrap();
        app.connection_manager
            .disconnect(&PHONE.into(), generation)
            .await
            .unwrap();
        assert!(device.call::<_, _, ()>("acceptPairing", &()).await.is_err());
        assert!(!device
            .get_property::<bool>("isPairRequestedByPeer")
            .await
            .unwrap());
    })
    .await
    .unwrap();
}

/// A clipboard backend whose watcher the test drives by hand.
struct ManualClipboard {
    sender: Arc<Mutex<Option<tokio::sync::mpsc::UnboundedSender<String>>>>,
}
impl rust_connect::plugins::clipboard::ClipboardBackend for ManualClipboard {
    fn name(&self) -> &str {
        "manual"
    }
    fn set(&self, _: &str) -> rust_connect::Result<()> {
        Ok(())
    }
    fn spawn_watcher(
        &self,
        tx: tokio::sync::mpsc::UnboundedSender<String>,
    ) -> rust_connect::Result<()> {
        *self.sender.lock().unwrap() = Some(tx);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn desktop_clipboard_never_reaches_a_phone_that_is_not_paired() {
    use rust_connect::protocol::{CertificateManager, ConnectionManager, Identity};
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    app.cert_manager
        .ensure_own_certificate(DESKTOP, "Desktop")
        .unwrap();
    app.connection_manager
        .set_device_identity(DESKTOP, "Desktop");
    let local = Identity::new(
        DESKTOP.into(),
        "Desktop".into(),
        DeviceType::Desktop,
        vec!["kdeconnect.clipboard".into()],
        vec!["kdeconnect.clipboard".into()],
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = tokio_util::sync::CancellationToken::new();
    let stop = cancel.clone();
    let service = rust_connect::protocol::listener::TcpListenerService::new(app.clone(), local);
    let task = tokio::spawn(async move { service.run_from_bound(listener, stop).await.unwrap() });
    // A peer that completed the TLS handshake but never paired.
    let stranger_dir = tempfile::tempdir().unwrap();
    let certs = Arc::new(CertificateManager::new(stranger_dir.path().into()));
    certs.init().unwrap();
    certs.ensure_own_certificate(PHONE, "Never paired").unwrap();
    let stranger = ConnectionManager::new(certs).unwrap();
    stranger.set_device_identity(PHONE, "Never paired");
    let identity = Identity::new(
        PHONE.into(),
        "Never paired".into(),
        DeviceType::Phone,
        vec!["kdeconnect.clipboard".into()],
        vec!["kdeconnect.clipboard".into()],
    );
    stranger
        .connect_to_device(&identity, addr, None)
        .await
        .unwrap();
    until(|| async { app.connection_manager.is_connected(&PHONE.into()).await }).await;
    assert!(!app.pairing_handler.is_paired(&PHONE.into()).await);
    let sender = Arc::new(Mutex::new(None));
    app.plugins.clipboard.set_backend(Arc::new(ManualClipboard {
        sender: sender.clone(),
    }));
    sender
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .send("synthetic clipboard text".into())
        .unwrap();
    let received = tokio::time::timeout(
        Duration::from_millis(700),
        stranger.recv_packet(&DESKTOP.into()),
    )
    .await;
    cancel.cancel();
    app.shutdown.cancel();
    task.await.unwrap();
    assert!(
        received.is_err(),
        "an unpaired peer received the desktop clipboard: {received:?}"
    );
}

#[tokio::test]
async fn a_pairing_kept_only_as_its_certificate_stays_trusted_and_pinned() {
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    // The phone's certificate as some installs keep it, with no fingerprint.
    let phone_dir = tempfile::tempdir().unwrap();
    let phone = rust_connect::protocol::CertificateManager::new(phone_dir.path().into());
    phone.init().unwrap();
    phone.ensure_own_certificate(PHONE, "Phone").unwrap();
    std::fs::copy(
        phone_dir.path().join("own.crt"),
        app.settings.cert_dir.join(format!("{PHONE}_peer.crt")),
    )
    .unwrap();
    std::fs::write(
        temp.path().join("paired.json"),
        serde_json::to_vec(&serde_json::json!({ PHONE: chrono::Utc::now() })).unwrap(),
    )
    .unwrap();
    app.pairing_handler.load_from_disk().await.unwrap();
    assert!(app.pairing_handler.is_paired(&PHONE.into()).await);
    assert!(app.cert_manager.has_peer_fingerprint(PHONE));
}

#[tokio::test]
async fn a_paired_phone_without_its_certificate_pin_is_not_trusted() {
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    // As left by an unpair cut short or a partial restore.
    std::fs::write(
        temp.path().join("paired.json"),
        serde_json::to_vec(&serde_json::json!({ PHONE: chrono::Utc::now() })).unwrap(),
    )
    .unwrap();
    app.pairing_handler.load_from_disk().await.unwrap();
    assert!(!app.cert_manager.has_peer_fingerprint(PHONE));
    assert!(!app.pairing_handler.is_paired(&PHONE.into()).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_pin_does_not_let_another_certificate_act_as_the_paired_phone() {
    use rust_connect::protocol::{CertificateManager, ConnectionManager, Identity};
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    app.cert_manager
        .ensure_own_certificate(DESKTOP, "Desktop")
        .unwrap();
    app.connection_manager
        .set_device_identity(DESKTOP, "Desktop");
    let stale = HashMap::from([(PHONE, chrono::Utc::now())]);
    std::fs::write(
        temp.path().join("paired.json"),
        serde_json::to_vec(&stale).unwrap(),
    )
    .unwrap();
    app.pairing_handler.load_from_disk().await.unwrap();
    let local = Identity::new(
        DESKTOP.into(),
        "Desktop".into(),
        DeviceType::Desktop,
        vec!["kdeconnect.clipboard".into()],
        vec![],
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = tokio_util::sync::CancellationToken::new();
    let stop = cancel.clone();
    let service = rust_connect::protocol::listener::TcpListenerService::new(app.clone(), local);
    let task = tokio::spawn(async move { service.run_from_bound(listener, stop).await.unwrap() });
    let other_dir = tempfile::tempdir().unwrap();
    let certs = Arc::new(CertificateManager::new(other_dir.path().into()));
    certs.init().unwrap();
    certs
        .ensure_own_certificate(PHONE, "Different key")
        .unwrap();
    let other = ConnectionManager::new(certs).unwrap();
    other.set_device_identity(PHONE, "Different key");
    let identity = Identity::new(
        PHONE.into(),
        "Different key".into(),
        DeviceType::Phone,
        vec![],
        vec!["kdeconnect.clipboard".into()],
    );
    other
        .connect_to_device(&identity, addr, None)
        .await
        .unwrap();
    other
        .send_packet(
            &DESKTOP.into(),
            &Packet::new(
                "kdeconnect.clipboard".into(),
                serde_json::json!({"content": "from a different certificate"}),
            ),
        )
        .await
        .unwrap();
    let injected = tokio::time::timeout(Duration::from_secs(2), async {
        while app.plugins.clipboard.get_content().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    cancel.cancel();
    app.shutdown.cancel();
    task.await.unwrap();
    assert!(
        !injected,
        "a never-approved certificate was treated as the paired phone"
    );
}

#[tokio::test]
async fn huge_page_numbers_return_an_empty_page() {
    use tower::ServiceExt;
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    for path in [
        format!("/api/v1/devices/{PHONE}/sms/threads"),
        "/api/v1/notifications".to_string(),
    ] {
        let request = axum::http::Request::builder()
            .uri(format!("{path}?page={}&limit=2", usize::MAX))
            .header("X-API-Key", "private-bus-test")
            .body(axum::body::Body::empty())
            .unwrap();
        let router = rust_connect::api::build_router(app.clone());
        let response = tokio::spawn(async move { router.oneshot(request).await })
            .await
            .expect("the request must not panic")
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK, "{path}");
    }
}

#[tokio::test]
async fn the_event_stream_accepts_a_percent_encoded_api_key() {
    use tower::ServiceExt;
    let temp = tempfile::tempdir().unwrap();
    let app = Arc::new(
        AppState::new_without_input(
            AppSettings::new_with_data_dir(temp.path().into())
                .with_api_keys(vec!["review/key+value=".into()]),
        )
        .unwrap(),
    );
    let status = |uri: &'static str| {
        let router = rust_connect::api::build_router(app.clone());
        async move {
            router
                .oneshot(
                    axum::http::Request::builder()
                        .uri(uri)
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
                .status()
        }
    };
    // As encodeURIComponent writes the key.
    assert_eq!(
        status("/api/v1/events?api_key=review%2Fkey%2Bvalue%3D").await,
        axum::http::StatusCode::OK
    );
    assert_eq!(
        status("/api/v1/events?api_key=%zz").await,
        axum::http::StatusCode::UNAUTHORIZED
    );
    // The query form stays limited to the event stream.
    assert_eq!(
        status("/api/v1/devices?api_key=review%2Fkey%2Bvalue%3D").await,
        axum::http::StatusCode::UNAUTHORIZED
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_claimant_cannot_take_the_daemons_bus_name() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let service = DBusService::claim(
        app.clone(),
        zbus::connection::Builder::address(bus.address.as_str()).unwrap(),
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let other = bus.connect(None).await;
    use zbus::fdo::RequestNameFlags;
    let taken = other
        .request_name_with_flags(
            "org.kde.kdeconnect",
            RequestNameFlags::ReplaceExisting | RequestNameFlags::DoNotQueue,
        )
        .await;
    assert!(
        !matches!(taken, Ok(zbus::fdo::RequestNameReply::PrimaryOwner)),
        "another connection took the daemon's name: {taken:?}"
    );
    let owner = zbus::fdo::DBusProxy::new(&other)
        .await
        .unwrap()
        .get_name_owner("org.kde.kdeconnect".try_into().unwrap())
        .await
        .unwrap();
    assert_ne!(
        Some(owner.as_str()),
        other.unique_name().map(|n| n.as_str())
    );
    service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_discovered_device_gets_its_dbus_object_without_a_connection() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    // A plugin signal arriving shows the startup resynchronization is over.
    let client = bus.connect(None).await;
    let battery = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa/battery",
        "org.kde.kdeconnect.device.battery",
    )
    .await
    .unwrap();
    let mut ready = battery.receive_signal("refreshed").await.unwrap();
    app.plugin_events
        .broadcast(rust_connect::plugins::PluginEvent::Battery {
            device_id: PHONE.into(),
            current_charge: 50,
            is_charging: false,
        });
    tokio::time::timeout(Duration::from_secs(3), ready.next())
        .await
        .unwrap()
        .unwrap();
    // What discovery does for a phone it has not seen before.
    let newcomer = "newphoneaaaaaaaaaaaaaaaaaaaaaaaa";
    app.registry
        .upsert_device(Device::new(
            newcomer.into(),
            "New phone".into(),
            DeviceType::Phone,
            8,
        ))
        .await
        .unwrap();
    app.broadcaster
        .broadcast(rust_connect::device::DeviceEvent::Discovered {
            device_id: newcomer.into(),
            device_name: "New phone".into(),
            device_type: DeviceType::Phone,
        });
    let path = format!("/modules/kdeconnect/devices/{newcomer}");
    let proxy = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        path.as_str(),
        "org.kde.kdeconnect.device",
    )
    .await
    .unwrap();
    let found = tokio::time::timeout(Duration::from_secs(5), async {
        while proxy.get_property::<String>("name").await.as_deref() != Ok("New phone") {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    service.stop().await;
    assert!(found.is_ok(), "the discovered device has no D-Bus object");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_contact_mirror_recovers_after_a_failed_write() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let _phone = loopback_phone(&app).await;
    let root = temp.path().join("contacts");
    let directory = root.join(format!("kdeconnect-{PHONE}"));
    std::fs::create_dir_all(&directory).unwrap();
    let stale = directory.join("old.vcf");
    std::fs::write(&stale, b"BEGIN:VCARD\nFN:Old contact\nEND:VCARD").unwrap();
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        root,
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    // The mirror's folder is briefly unusable while an empty contact list arrives.
    let aside = temp.path().join("contacts-aside");
    std::fs::rename(&directory, &aside).unwrap();
    std::fs::write(&directory, b"in the way").unwrap();
    app.plugins
        .contacts
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.contacts.response_uids_timestamps".into(),
                serde_json::json!({"uids": []}),
            ),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    std::fs::remove_file(&directory).unwrap();
    std::fs::rename(&aside, &directory).unwrap();
    let recovered = tokio::time::timeout(Duration::from_secs(8), async {
        while stale.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    service.stop().await;
    assert!(
        recovered.is_ok(),
        "the mirror never retried its failed write"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn desktop_history_deletion_survives_replay_restart_and_preserves_other_threads() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = paired_state(temp.path()).await;
    let packet = |thread: i64, date: i64, identifier: &str| {
        Packet::new(
            "kdeconnect.sms.messages".into(),
            serde_json::json!({"messages":[{"thread_id":thread,"_id":thread,"date":date,"type":1,"body":"fixture",
            "attachments":[{"part_id":1,"mime_type":"image/jpeg","unique_identifier":identifier}]}]}),
        )
    };
    for (thread, identifier) in [(1, "removed"), (2, "kept")] {
        app.plugins
            .sms
            .handle_packet(PHONE, packet(thread, 10, identifier))
            .await
            .unwrap();
        let path = app.plugins.sms.attachment_path(PHONE, identifier).unwrap();
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, b"fixture media").unwrap();
    }
    app.plugins
        .sms
        .handle_packet("other-phone", packet(1, 10, "other"))
        .await
        .unwrap();
    let removed = app.plugins.sms.attachment_path(PHONE, "removed").unwrap();
    let kept = app.plugins.sms.attachment_path(PHONE, "kept").unwrap();
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let proxy = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "org.kde.kdeconnect.device.conversations",
    )
    .await
    .unwrap();
    let before: i64 = proxy
        .call("forgetConversations", &(vec![1i64],))
        .await
        .unwrap();
    assert!(before > 10);
    assert!(app.plugins.sms.get_thread(PHONE, 1).is_empty());
    assert_eq!(app.plugins.sms.get_thread(PHONE, 2).len(), 1);
    assert_eq!(app.plugins.sms.get_thread("other-phone", 1).len(), 1);
    assert!(!removed.exists());
    assert!(kept.exists());
    let cutoffs: HashMap<i64, i64> = proxy.call("deletionCutoffs", &()).await.unwrap();
    assert_eq!(cutoffs.get(&1), Some(&before));
    app.plugins
        .sms
        .handle_packet(PHONE, packet(1, 10, "removed"))
        .await
        .unwrap();
    assert!(app.plugins.sms.get_thread(PHONE, 1).is_empty());
    app.plugins.sms.on_disconnected(PHONE).await;
    app.plugins.sms.on_connected(PHONE);
    app.plugins
        .sms
        .handle_packet(PHONE, packet(1, before, "removed"))
        .await
        .unwrap();
    assert!(app.plugins.sms.get_thread(PHONE, 1).is_empty());
    service.stop().await;
    let restarted = state(temp.path()).await;
    restarted
        .plugins
        .sms
        .handle_packet(PHONE, packet(1, 10, "removed"))
        .await
        .unwrap();
    assert!(restarted.plugins.sms.get_thread(PHONE, 1).is_empty());
    restarted
        .plugins
        .sms
        .handle_packet(PHONE, packet(1, before + 1, "new"))
        .await
        .unwrap();
    assert_eq!(restarted.plugins.sms.get_thread(PHONE, 1).len(), 1);
    assert_eq!(
        restarted.plugins.sms.get_thread(PHONE, 1)[0].date,
        Some(before + 1)
    );
    restarted
        .plugins
        .sms
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.sms.messages".into(),
                serde_json::json!({"messages":[{"thread_id":1,"_id":1,"read":1}]}),
            ),
        )
        .await
        .unwrap();
    assert_eq!(restarted.plugins.sms.get_thread(PHONE, 1)[0].read, Some(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_and_reconnect_replays_do_not_emit_new_incoming_messages() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = paired_state(temp.path()).await;
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let proxy = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "org.kde.kdeconnect.device.conversations",
    )
    .await
    .unwrap();
    let mut received = proxy.receive_signal("messageReceived").await.unwrap();
    let mut loaded = proxy.receive_signal("conversationLoaded").await.unwrap();
    let now = chrono::Utc::now().timestamp_millis();
    let packet = |uid: i64, date: i64| {
        Packet::new(
            "kdeconnect.sms.messages".into(),
            serde_json::json!({"messages":[{"thread_id":1,"_id":uid,"date":date,"type":1,"body":"fixture"}]}),
        )
    };
    app.plugins.sms.begin_conversation_refresh(PHONE);
    app.plugins
        .sms
        .handle_packet(PHONE, packet(1, now - 10000))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), loaded.next())
        .await
        .unwrap()
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(150), received.next())
            .await
            .is_err()
    );
    app.plugins
        .sms
        .handle_packet(PHONE, packet(2, now + 1000))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), received.next())
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), loaded.next())
        .await
        .unwrap()
        .unwrap();
    app.plugins.sms.on_disconnected(PHONE).await;
    app.plugins.sms.on_connected(PHONE);
    app.plugins
        .sms
        .handle_packet(PHONE, packet(2, now + 1000))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), loaded.next())
        .await
        .unwrap()
        .unwrap();
    // An offline history request still replays its cache, but cannot announce it as new.
    assert!(proxy
        .call::<_, _, ()>("requestConversation", &(1i64, 0i32, 50i32))
        .await
        .is_err());
    assert!(
        tokio::time::timeout(Duration::from_millis(150), received.next())
            .await
            .is_err()
    );
    service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repliable_notification_reply_uuid_churn_updates_reply_in_place_without_renotifying() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let phone = loopback_phone(&app).await;
    let desktop = Desktop::default();
    let seen = desktop.seen.clone();
    let hints = desktop.hints.clone();
    let _desktop_bus = zbus::connection::Builder::address(bus.address.as_str())
        .unwrap()
        .name("org.freedesktop.Notifications")
        .unwrap()
        .serve_at("/org/freedesktop/Notifications", desktop)
        .unwrap()
        .build()
        .await
        .unwrap();
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let notifications = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa/notifications",
        "org.kde.kdeconnect.device.notifications",
    )
    .await
    .unwrap();
    let id = "0|com.google.android.apps.messaging|7|null|10001";
    app.plugins
        .notification
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.notification".into(),
                serde_json::json!({
                    "id": id,
                    "appName": "Messages",
                    "title": "Alice",
                    "text": "Are you free?",
                    "time": "1700000000000",
                    "requestReplyId": "reply-uuid-initial"
                }),
            ),
        )
        .await
        .unwrap();
    until(|| async { seen.lock().unwrap().len() == 1 }).await;
    assert!(!hints.lock().unwrap()[0].contains_key("x-mainstream-silent"));
    // Android mints a fresh random requestReplyId on wake/reconnect while content/time/icon stay identical.
    app.plugins
        .notification
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.notification".into(),
                serde_json::json!({
                    "id": id,
                    "appName": "Messages",
                    "title": "Alice",
                    "text": "Are you free?",
                    "time": "1700000000000",
                    "requestReplyId": "reply-uuid-rotated"
                }),
            ),
        )
        .await
        .unwrap();
    // Barrier notification proves the rotated-UUID packet was already processed by the D-Bus loop.
    app.plugins
        .notification
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.notification".into(),
                serde_json::json!({
                    "id": "barrier-notif",
                    "appName": "Notes",
                    "title": "Sync",
                    "text": "Barrier"
                }),
            ),
        )
        .await
        .unwrap();
    until(|| async { seen.lock().unwrap().len() == 2 }).await;
    assert_eq!(seen.lock().unwrap().len(), 2);
    assert_eq!(seen.lock().unwrap()[1].0, "Sync");
    let item = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        format!(
            "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa/notifications/{}",
            rust_connect::utils::compat::component(id)
        ),
        "org.kde.kdeconnect.device.notifications.notification",
    )
    .await
    .unwrap();
    assert_eq!(
        item.get_property::<String>("replyId").await.unwrap(),
        "reply-uuid-rotated"
    );
    notifications
        .call::<_, _, ()>("sendReply", &(id, "On my way"))
        .await
        .unwrap();
    let reply = tokio::time::timeout(
        Duration::from_secs(3),
        phone.manager.recv_packet(&DESKTOP.into()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(reply.packet_type, "kdeconnect.notification.reply");
    assert_eq!(
        reply.body,
        serde_json::json!({"requestReplyId": "reply-uuid-rotated", "message": "On my way"})
    );
    service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn silent_notifications_and_replays_emit_mainstream_silent_hint_while_new_content_and_calls_do_not()
{
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let desktop = Desktop::default();
    let seen = desktop.seen.clone();
    let hints = desktop.hints.clone();
    let desktop_bus = zbus::connection::Builder::address(bus.address.as_str())
        .unwrap()
        .name("org.freedesktop.Notifications")
        .unwrap()
        .serve_at("/org/freedesktop/Notifications", desktop)
        .unwrap()
        .build()
        .await
        .unwrap();
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let silent_packet = || {
        Packet::new(
            "kdeconnect.notification".into(),
            serde_json::json!({
                "id": "silent-sync-1",
                "appName": "Messages",
                "title": "Bob",
                "text": "Synced while waking",
                "time": "1700000000000",
                "silent": true
            }),
        )
    };
    app.plugins
        .notification
        .handle_packet(PHONE, silent_packet())
        .await
        .unwrap();
    until(|| async { seen.lock().unwrap().len() == 1 }).await;
    {
        let guard = hints.lock().unwrap();
        assert_eq!(
            bool::try_from(&guard[0]["x-mainstream-silent"]).unwrap(),
            true
        );
        assert_eq!(bool::try_from(&guard[0]["suppress-sound"]).unwrap(), true);
    }
    // After a notification server restart (NameOwnerChanged), silent replay still emits x-mainstream-silent.
    drop(desktop_bus);
    let replay = Desktop::default();
    let replay_seen = replay.seen.clone();
    let replay_hints = replay.hints.clone();
    let _restarted = zbus::connection::Builder::address(bus.address.as_str())
        .unwrap()
        .name("org.freedesktop.Notifications")
        .unwrap()
        .serve_at("/org/freedesktop/Notifications", replay)
        .unwrap()
        .build()
        .await
        .unwrap();
    until(|| async {
        app.plugins
            .notification
            .handle_packet(PHONE, silent_packet())
            .await
            .unwrap();
        !replay_seen.lock().unwrap().is_empty()
    })
    .await;
    {
        let guard = replay_hints.lock().unwrap();
        assert_eq!(
            bool::try_from(&guard[0]["x-mainstream-silent"]).unwrap(),
            true
        );
        assert_eq!(bool::try_from(&guard[0]["suppress-sound"]).unwrap(), true);
    }
    let wait_for_body = |needle: &'static str| {
        let seen = replay_seen.clone();
        async move {
            let mut found = None;
            until(|| {
                let seen = seen.clone();
                let pos = seen
                    .lock()
                    .unwrap()
                    .iter()
                    .position(|(_, body, _)| body == needle);
                found = pos;
                async move { pos.is_some() }
            })
            .await;
            found.unwrap()
        }
    };
    // Genuinely new content (fresh id and updated text on an existing id) must NOT set x-mainstream-silent.
    app.plugins
        .notification
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.notification".into(),
                serde_json::json!({
                    "id": "live-chat-1",
                    "appName": "Signal",
                    "title": "Carol",
                    "text": "First message",
                    "time": "1700000001000"
                }),
            ),
        )
        .await
        .unwrap();
    let idx = wait_for_body("First message").await;
    assert!(!replay_hints.lock().unwrap()[idx].contains_key("x-mainstream-silent"));
    assert!(!replay_hints.lock().unwrap()[idx].contains_key("suppress-sound"));

    app.plugins
        .notification
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.notification".into(),
                serde_json::json!({
                    "id": "live-chat-1",
                    "appName": "Signal",
                    "title": "Carol",
                    "text": "Second message with new text",
                    "time": "1700000002000"
                }),
            ),
        )
        .await
        .unwrap();
    let idx = wait_for_body("Second message with new text").await;
    assert!(!replay_hints.lock().unwrap()[idx].contains_key("x-mainstream-silent"));

    // Incoming calls must never set x-mainstream-silent.
    app.plugins
        .telephony
        .handle_packet(
            PHONE,
            Packet::new(
                "kdeconnect.telephony".into(),
                serde_json::json!({
                    "event": "ringing",
                    "phoneNumber": "+15550000001",
                    "contactName": "Mom"
                }),
            ),
        )
        .await
        .unwrap();
    let idx = wait_for_body("Incoming call from Mom").await;
    {
        let guard = replay_hints.lock().unwrap();
        assert_eq!(
            <&str>::try_from(&guard[idx]["x-kde-eventId"]).unwrap(),
            "callReceived"
        );
        assert!(!guard[idx].contains_key("x-mainstream-silent"));
    }
    service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn identical_content_repost_with_bumped_time_sets_mainstream_silent_even_after_settle() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let _phone = loopback_phone(&app).await;
    let desktop = Desktop::default();
    let seen = desktop.seen.clone();
    let hints = desktop.hints.clone();
    let _desktop_bus = zbus::connection::Builder::address(bus.address.as_str())
        .unwrap()
        .name("org.freedesktop.Notifications")
        .unwrap()
        .serve_at("/org/freedesktop/Notifications", desktop)
        .unwrap()
        .build()
        .await
        .unwrap();
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let client = bus.connect(None).await;
    let proxy = zbus::Proxy::new(
        &client,
        "org.kde.kdeconnect",
        "/modules/kdeconnect/devices/phoneaaaaaaaaaaaaaaaaaaaaaaaaaaa/notifications",
        "org.kde.kdeconnect.device.notifications",
    )
    .await
    .unwrap();
    let gmail = |time: &str, text: &str| {
        Packet::new(
            "kdeconnect.notification".into(),
            serde_json::json!({
                "id": "gmail-1",
                "appName": "Gmail",
                "title": "Inbox",
                "text": text,
                "time": time,
                "silent": false
            }),
        )
    };
    app.plugins
        .notification
        .handle_packet(PHONE, gmail("1700000000000", "Weekly digest"))
        .await
        .unwrap();
    until(|| async { seen.lock().unwrap().len() == 1 }).await;
    assert!(!hints.lock().unwrap()[0].contains_key("x-mainstream-silent"));

    // Same content with bumped posted_at while still active: still calls Notify, tagged x-mainstream-silent.
    app.plugins
        .notification
        .handle_packet(PHONE, gmail("1700000001000", "Weekly digest"))
        .await
        .unwrap();
    until(|| async { seen.lock().unwrap().len() == 2 }).await;
    {
        let guard = hints.lock().unwrap();
        assert_eq!(
            i64::try_from(&guard[1]["x-mainstream-phone-time"]).unwrap(),
            1700000001000
        );
        assert_eq!(
            bool::try_from(&guard[1]["x-mainstream-silent"]).unwrap(),
            true
        );
        assert!(!guard[1].contains_key("suppress-sound"));
    }

    // Disconnect + partial reconnect causes settle_notifications() to drop gmail-1 from Context.notifications,
    // while NotificationPlugin.dedupe_shadow still remembers its content signature.
    app.plugins.notification.on_disconnected(PHONE).await;
    app.broadcaster
        .broadcast(rust_connect::device::DeviceEvent::StateChanged {
            device_id: PHONE.into(),
            old_state: rust_connect::device::DeviceState::Disconnected,
            new_state: rust_connect::device::DeviceState::Connected,
        });
    app.plugins
        .notification
        .handle_packet(PHONE, resent("other-kept"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let active: Vec<String> = proxy.call("activeNotifications", &()).await.unwrap();
            if active.len() == 1 && active[0] == rust_connect::utils::compat::component("other-kept")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();

    // Gmail re-posts the same content with silent:false and a fresh timestamp after settle.
    let before_repost = seen.lock().unwrap().len();
    app.plugins
        .notification
        .handle_packet(PHONE, gmail("1700000002000", "Weekly digest"))
        .await
        .unwrap();
    until(|| async { seen.lock().unwrap().len() == before_repost + 1 }).await;
    {
        let guard = hints.lock().unwrap();
        assert_eq!(
            i64::try_from(&guard[before_repost]["x-mainstream-phone-time"]).unwrap(),
            1700000002000
        );
        assert_eq!(
            bool::try_from(&guard[before_repost]["x-mainstream-silent"]).unwrap(),
            true
        );
        assert!(!guard[before_repost].contains_key("suppress-sound"));
    }

    // Genuinely new content on the same id clears x-mainstream-silent so the popup fires.
    app.plugins
        .notification
        .handle_packet(PHONE, gmail("1700000003000", "Brand new email in thread"))
        .await
        .unwrap();
    until(|| async { seen.lock().unwrap().len() == before_repost + 2 }).await;
    assert!(!hints.lock().unwrap()[before_repost + 1].contains_key("x-mainstream-silent"));
    service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn old_mail_brought_back_by_a_gmail_restack_reaches_the_desktop_silent() {
    let bus = Bus::new();
    let temp = tempfile::tempdir().unwrap();
    let app = state(temp.path()).await;
    let desktop = Desktop::default();
    let seen = desktop.seen.clone();
    let hints = desktop.hints.clone();
    let _desktop_bus = zbus::connection::Builder::address(bus.address.as_str())
        .unwrap()
        .name("org.freedesktop.Notifications")
        .unwrap()
        .serve_at("/org/freedesktop/Notifications", desktop)
        .unwrap()
        .build()
        .await
        .unwrap();
    let service = DBusService::on_connection(
        app.clone(),
        bus.connect(Some("org.kde.kdeconnect")).await,
        temp.path().join("contacts"),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    // (mail, phone time, removed by the phone, arrives silent)
    let steps = [
        ("old", 1_700_000_000_000_i64, false, false),
        ("kept", 1_700_000_060_000, false, false),
        ("old", 0, true, false),
        ("new", 1_700_090_000_000, false, false),
        ("kept", 1_700_090_000_040, false, true),
        ("old", 1_700_090_000_080, false, true),
    ];
    let mut shown = 0;
    for (mail, time, removed, silent) in steps {
        let id = format!("0|com.google.android.gm|{mail}|gig:1:INBOX|10254");
        let body = if removed {
            serde_json::json!({ "id": id, "isCancel": true })
        } else {
            serde_json::json!({
                "id": id, "appName": "Gmail", "title": mail, "text": mail,
                "time": time.to_string()
            })
        };
        app.plugins
            .notification
            .handle_packet(PHONE, Packet::new("kdeconnect.notification".into(), body))
            .await
            .unwrap();
        if removed {
            continue;
        }
        shown += 1;
        until(|| async { seen.lock().unwrap().len() == shown }).await;
        assert_eq!(seen.lock().unwrap()[shown - 1].0, mail);
        assert_eq!(
            hints.lock().unwrap()[shown - 1].contains_key("x-mainstream-silent"),
            silent,
            "{mail} at {time}"
        );
    }
    service.stop().await;
}
