use std::io;
use std::net::{Ipv4Addr, UdpSocket};
use std::sync::{Arc, Mutex};
use std::thread::spawn;
use std::time::{Duration, SystemTime};
use bincode::{Decode, Encode};
use bincode::config::{BigEndian, Configuration, Fixint};
use gethostname::gethostname;
use local_ip_address::local_ip;
use serde::{Deserialize, Serialize};

const UDP_DISCOVERY_PORT: u16 = 8233;
const DISCOVERY_HEADER_MAX_SIZE: usize = 128;
const AUSTORRENT_PKT_STRING: &[u8] =
    &[0x1a, 0xcf, 0xfc, 0x1d, 0x61, 0x75, 0x73, 0x74, 0x6F, 0x72, 0x72, 0x65, 0x6E, 0x74, 0x50, 0x6B, 0x74];
const PEER_EXPIRATION_TIME: Duration = Duration::from_secs(60);
#[derive(Serialize, Deserialize, Encode, Decode, Clone, PartialEq, Eq)]
pub struct Peer {
    name: String,
    ip: String,
    port: u16,
}

impl Peer {
    pub fn new(name: String, ip: String, port: u16) -> Self {
        Peer { name, ip, port }
    }
    pub fn name(&self) -> &String {
        &self.name
    }
    pub fn ip(&self) -> &String {
        &self.ip
    }
    pub fn port(&self) -> &u16 {
        &self.port
    }
}
#[derive(Eq, PartialEq, Clone)]
pub struct PeerEntry {
    peer: Peer,
    timestamp: SystemTime,
}

impl PeerEntry {
    pub fn new(peer: Peer, timestamp: SystemTime, valid: bool) -> Self {
        PeerEntry { peer, timestamp}
    }

    pub fn peer(&self) -> &Peer {
        &self.peer
    }

    pub fn timestamp(&self) -> &SystemTime {
        &self.timestamp
    }

    pub fn set_timestamp(&mut self, timestamp: SystemTime) {
        self.timestamp = timestamp;
    }

}

#[derive(Serialize, Deserialize, Encode, Decode, PartialEq, Eq)]

enum DiscoveryType {
    INITIAL,
    RESPONSE,
}

#[derive(Serialize, Deserialize, Encode, Decode)]
struct DiscoveryHeader {
    pkt_begin: Vec<u8>,
    peer_info: Peer,
    discovery_type: DiscoveryType,
}

impl DiscoveryHeader {
    pub fn new(pkt_begin: Vec<u8>, peer_info: Peer, discovery_type: DiscoveryType) -> Self {
        DiscoveryHeader { pkt_begin, peer_info , discovery_type }
    }

    pub fn pkt_begin(&self) -> &[u8] {
        &self.pkt_begin
    }
    pub fn peer_info(&self) -> &Peer {
        &self.peer_info
    }

    pub fn discovery_type(&self) -> &DiscoveryType {
        &self.discovery_type
    }
}

pub fn get_new_peer_list(port: u16, search_cadence: u32) -> Arc<Mutex<Vec<PeerEntry>>> {

    let peer_list: Mutex<Vec<PeerEntry>> = Mutex::new(vec![]);


    let mut_ptr = Arc::new(peer_list);
    let mut_clone = mut_ptr.clone();
    let thread = spawn(move || {
        find_peers(mut_clone, port, search_cadence);
    });

    mut_ptr
}

fn find_peers(peer_list_mut: Arc<Mutex<Vec<PeerEntry>>>, port: u16, search_cadence: u32) {

    let udp_socket = UdpSocket::bind(format!("{}:{UDP_DISCOVERY_PORT}", local_ip().expect("could not get local ip"))).expect("could not bind to broadcast address");
    udp_socket.set_broadcast(true).expect("could not set broadcast option");
    udp_socket.set_read_timeout(Some(Duration::from_secs(search_cadence as u64))).expect("could not set read timeout");
    //udp_socket.connect(broadcast_addr).expect("could not connect to broadcast address");

    //dbg!(&udp_socket);
    send_discovery_header(&udp_socket, port, DiscoveryType::INITIAL); // intitial broadcast

    loop {
        let mut buf = [0; DISCOVERY_HEADER_MAX_SIZE];
        let recvd_num = match udp_socket.recv_from(&mut buf) {
            Ok((num, _)) => num,
            Err(e) => {

                if e.kind() != io::ErrorKind::TimedOut && e.kind() != io::ErrorKind::WouldBlock {
                    println!("Error on discovery: {}", e);
                    continue;
                }
                send_discovery_header(&udp_socket, port, DiscoveryType::INITIAL);
                continue;

            },
        };

        // todo: make this a constant/globally configurable somehow
        let trans_config =  bincode::config::standard().with_big_endian().with_fixed_int_encoding();
        let peer_entry = decode_discovery_header(&buf[..recvd_num], &trans_config);

        if proc_peer_entry(peer_entry.peer_info, peer_list_mut.clone()) && peer_entry.discovery_type == DiscoveryType::INITIAL {
            send_discovery_header(&udp_socket, port, DiscoveryType::RESPONSE);
        }

    }
}

fn decode_discovery_header(buf: &[u8], trans_config: &Configuration<BigEndian, Fixint>) -> DiscoveryHeader {
    let header:(DiscoveryHeader, usize) = bincode::decode_from_slice(&buf[..], *trans_config).expect("bad discovery header");
    header.0
}

fn proc_peer_entry(peer_entry: Peer, peer_list_mut: Arc<Mutex<Vec<PeerEntry>>>) -> bool {
    let mut peer_list = peer_list_mut.lock().expect("could not unlock peer list for peer addition");
    let my_name = gethostname().to_str().expect("Couldn't get gethostname").to_owned().to_string();

    if peer_entry.name == my_name  {
        return false;
    }

    check_peer_list(&mut peer_list);

    if let Some(peer) = peer_list.iter().find(|p| p.peer().name() == peer_entry.name()) {
        false
    }
    else {
        let peer_entry = PeerEntry::new(peer_entry, SystemTime::now(), true);
        peer_list.push(peer_entry);
        true
    }

}

pub fn check_peer_list_mut(peer_list_mut: Arc<Mutex<Vec<PeerEntry>>>) {
    let mut peer_list = peer_list_mut.lock().expect("could not unlock peer list for peer addition");
    check_peer_list(&mut peer_list);
}

fn check_peer_list(peer_list: &mut Vec<PeerEntry>) {
    let peer_list_iter = peer_list.iter_mut();
    let mut expired_peers: Vec<PeerEntry> = vec![];
    // find expired peers
    for peer_entry in peer_list_iter {
        if SystemTime::now().duration_since(peer_entry.timestamp).unwrap() > PEER_EXPIRATION_TIME {
            expired_peers.push(peer_entry.clone());
        }
    }

    // cull expired peers
    for peer_entry in expired_peers {
        peer_list.retain(|p| {
            p != &peer_entry
        })
    }
}

fn send_discovery_header(udp_socket: &UdpSocket, open_port: u16, discovery_type: DiscoveryType) {
    let my_ip = local_ip().expect("Couldn't get local ip address").to_string();
    let my_name = gethostname().to_str().expect("Couldn't get gethostname").to_owned().to_string();

    let peer_info = Peer::new(my_name, my_ip, open_port);

    let discovery_header = DiscoveryHeader::new(AUSTORRENT_PKT_STRING.to_vec(), peer_info, discovery_type);

    // todo: make this a constant/globally configurable somehow
    let trans_config =  bincode::config::standard().with_big_endian().with_fixed_int_encoding();

    let header_bytes = bincode::encode_to_vec(&discovery_header, trans_config).expect("Could not encode discovery header");

    udp_socket.send_to(&header_bytes[..], format!("{}:{UDP_DISCOVERY_PORT}", Ipv4Addr::BROADCAST)).expect("could not send discovery header");

}