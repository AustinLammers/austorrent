use std::any::Any;
use std::cmp::PartialEq;
use std::fs;
use std::fs::File;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::thread::{spawn, JoinHandle};
use std::time::Duration;
use bincode::config::{BigEndian, Configuration, Fixint};
use bincode::{Decode, Encode};
use serde::{Serialize, Deserialize};



const DEFAULT_SEARCH_PERIOD: u32 = 30;
const FILE_CHUNK_SIZE: u32 = 4096;
pub const DEFAULT_PORT: u32 = 8000;
pub const TRANSFER_HEADER_MAX_SIZE: usize = 128;
pub const END_OF_HEADER_SYNC: u32 = 0x1acffc1d;

pub const END_OF_HEADER_SYNC_0: u8 = (END_OF_HEADER_SYNC >> 24 & 0xff) as u8;
pub const END_OF_HEADER_SYNC_1: u8 = (END_OF_HEADER_SYNC >> 16 & 0xff) as u8;
pub const END_OF_HEADER_SYNC_2: u8 = (END_OF_HEADER_SYNC >> 8 & 0xff) as u8;
pub const END_OF_HEADER_SYNC_3: u8 = (END_OF_HEADER_SYNC & 0xff) as u8;


#[derive(Serialize, Deserialize, Encode, Decode, PartialEq, Eq)]

enum OPCODE {
    REQ,
    RES,
    LST,
}

#[derive(Serialize, Deserialize, Encode, Decode)]
struct TransferHeader {
    filename: String,
    file_length: u32,
    opcode: OPCODE,
    eoh: u32
}

impl TransferHeader {

    pub fn new(filename: &String, file_length: u32, opcode: OPCODE) -> Result<Self, String>{
        if filename.len() == 0
        {
            return Err(format!("Some fields are invalid, filename={filename}"));
        }

        Ok(TransferHeader{
            filename: filename.to_string(),
            file_length,
            opcode,
            eoh: END_OF_HEADER_SYNC
        })

    }
}

pub struct Config {
    source_dir: PathBuf,
    download_dir: PathBuf,
    search_period: u32,
    my_port: u32,
    other_port: u32 // this should be removed later
}

impl Config {

    pub fn clone(&self) -> Config {
        Config::new_with_paths(self.download_dir.clone(), self.source_dir.clone(), self.search_period.clone(), self.my_port.clone(), self.other_port.clone()).expect("could not create config from PathBufs")
    }

    pub fn new_with_paths(download_dir: PathBuf, source_dir: PathBuf, period: u32, my_portno: u32, other_portno: u32) -> Result<Config, String> {

        Ok(Config {
            source_dir,
            download_dir,
            search_period: period,
            my_port: my_portno,
            other_port: other_portno
        })
    }
    pub fn new_with_strings(download_dir: String, source_dir: String, period: u32, my_portno: u32, other_portno: u32) -> Result<Config, String> {

        let download_path = PathBuf::from(&download_dir);
        let source_path = PathBuf::from(&source_dir);

        if download_path.exists() && (source_dir == "" || source_path.exists()) {
            println!("found target directories");
            Ok(Config {
                source_dir: source_path,
                download_dir: download_path,
                search_period: period,
                my_port: my_portno,
                other_port: other_portno            })
        }
        else {
            Err(String::from("One or more of the specified paths do not exist"))
        }

    }

    pub fn source_dir(&self) -> &PathBuf {
        &self.source_dir
    }

    pub fn download_dir(&self) -> &PathBuf {
        &self.download_dir
    }

    pub fn search_period(&self) -> u32 {
        self.search_period
    }

    pub fn my_port(&self) -> u32 {
        self.my_port
    }

    pub fn other_port(&self) -> u32 {
        self.other_port
    }
}

pub fn read_config_from_file() -> Result<Config, String> {
    let config_file_contents =
        match fs::read_to_string("./config.txt") {
            Ok(file) => file,
            Err(_) => return Err(String::from("File not found"))
        };

    parse_config_contents(config_file_contents)

}

fn parse_config_contents(config_contents: String) -> Result<Config, String> {
    let split_contents = config_contents.split('\n');

    let mut source_dir = "";
    let mut download_dir = "";
    let mut search_period = DEFAULT_SEARCH_PERIOD;
    let mut my_portno = DEFAULT_PORT;
    let mut other_portno = DEFAULT_PORT + 1;

    for content in split_contents {
        let pair = content.split(": ").collect::<Vec<&str>>();
        let key = pair[0];
        let value = pair[1].trim();
        match key {
            "source_dir" => {source_dir = value;},
            "download_dir" => {download_dir = value;}
            "search_period" => {search_period = value.parse::<u32>().unwrap_or(DEFAULT_SEARCH_PERIOD);}
            "my_port" => {my_portno = value.parse::<u32>().unwrap_or(DEFAULT_PORT);}
            "other_port" => {other_portno = value.parse::<u32>().unwrap_or(DEFAULT_PORT+1);}
            _ => println!("Unkown key '{key}' with value '{value}' in config file")
        };
    }

    println!("Parsed config params: source_dir={source_dir}, download_dir={download_dir}, search_period={search_period}, my port number={my_portno}, looking to port={other_portno}");
    let config = match Config::new_with_strings(String::from(download_dir), String::from(source_dir), search_period, my_portno, other_portno) {
        Ok(conf) => conf,
        Err(err) => return Err(err)
    };

    Ok(config)

}

pub fn listen_for_connections(config : &Config) -> Result<(), String> {
    let port = config.my_port();
    let listener = match TcpListener::bind(format!("127.0.0.1:{port}")) {
        Ok(l) => l,
        Err(e)=> return Err(String::from(format!("Error creating TCP listener: {}", e.to_string())))
    };

    let bound_addr = listener.local_addr().expect("could not get local address");
    println!("Listening for peers on {bound_addr}...");

    loop {
        let (stream, addr) : (TcpStream, SocketAddr) =
            match listener.accept() {
                Ok(c) => c,
                Err(e) => return Err(format!("could not accept incoming connection: {}", e.to_string()))
            };

        dbg!("Recieved connection, creating new thread to pickup connection...");

        let config_copy = config.clone();
        let new_thread = spawn(move || {
            handle_connection(stream, &config_copy)
        });
        
    }
}

//consume the stream
fn handle_connection(mut stream: TcpStream, config: &Config) {

    let mut header_bytes: Vec<u8>= vec!(0; TRANSFER_HEADER_MAX_SIZE);
    stream.read(&mut header_bytes[..]).expect("could not read initial header");
    let trans_config =  bincode::config::standard().with_big_endian().with_fixed_int_encoding();

    let header = decode_header(&header_bytes[..], &trans_config);

    send_file(&mut stream, header.filename, config).expect("could not send file");
}

fn find_eoh(buf: &[u8]) -> Result<usize, String> {
    let sync_pattern: Vec<u8> = vec![{END_OF_HEADER_SYNC_0, END_OF_HEADER_SYNC_1, END_OF_HEADER_SYNC_2, END_OF_HEADER_SYNC_3}];
    if let Some(index) = buf.windows(size_of_val(&END_OF_HEADER_SYNC)).position(|window| window == TRANSFER_HEADER_MAX_SIZE) {
        println!("Found pattern at byte index: {}", index);
    } else {
        println!("Could not find pattern.");
    }
}

pub fn get_file(filename: String, from: String, config: &Config) -> Result<(), String> {

    let sock_addr = SocketAddr::new(from.parse().unwrap(), config.other_port() as u16);

    let header = TransferHeader::new( &filename, 0, OPCODE::REQ).expect("Could not create transfer header");

    let mut stream = match TcpStream::connect(sock_addr) {
        Ok(s) => s,
        Err(e) => {println!("Could not connect to client: {}", e.to_string());
        return Err(String::from("Could not connect to client"))
        }
    };

    let trans_config =  bincode::config::standard().with_big_endian().with_fixed_int_encoding();

    let bytes = bincode::encode_to_vec(&header, trans_config).expect("Could not encode request header");

    stream.write_all(&bytes).expect("Could not send request header");

    let mut recv_header: Vec<u8> = vec![0; TRANSFER_HEADER_MAX_SIZE];
    let mut header_reader = (&mut stream).take(size_of_val(&header) as u64);

    let mut bytes_read = 0;
    while bytes_read < TRANSFER_HEADER_MAX_SIZE {
        bytes_read = match header_reader.read(&mut recv_header) {
            Ok(n) => bytes_read + n,
            Err(e) => return Err(format!("Could not read header: {}", e.to_string()))
        };
    }

    let recv_header = decode_header(&*recv_header, &trans_config);
    if recv_header.opcode != OPCODE::RES {
        return Err("Server Error recieved".to_string());
    }

    let filepath = PathBuf::from(format!("{}\\{}", config.download_dir().to_str().expect("could not get source path string"), filename));
    let file_handle = File::create(PathBuf::from(&header.filename)).expect("Could not open file");

    write_file_from_stream(&recv_header, file_handle, &mut stream);

    Ok(())

}

fn write_file_from_stream(header: &TransferHeader, mut file: File, stream: &mut TcpStream) {
    let mut buf = vec!();
    stream.read_to_end(&mut buf).expect("Could not read stream");

    file.write(&buf).expect("Could not write to file");
}

fn decode_header(buf: &[u8], trans_config: &Configuration<BigEndian, Fixint>) -> TransferHeader {
    let header = bincode::decode_from_slice(&buf[..], *trans_config).expect("bad header");
    header.0
}

pub fn send_file(stream: &mut TcpStream, filename: String, config: &Config) -> Result<(), String> {
    let header = TransferHeader::new(&filename, 0, OPCODE::RES).expect("Could not create transfer header");

    let trans_config =  bincode::config::standard().with_big_endian().with_fixed_int_encoding();

    let mut header_bytes = bincode::encode_to_vec(&header, trans_config).expect("Could not encode response header");

    let filepath = PathBuf::from(format!("{}\\{}", config.source_dir().to_str().expect("could not get source path string"), filename));

    let mut file = File::open(PathBuf::from(&filepath)).expect("Could not open file");
    let file_meta = file.metadata().expect("Could not get file metadata");

    let file_len = file_meta.len();
    let mut file_bytes:Vec<u8> = vec!();
    file.read_to_end(&mut file_bytes).expect("could not read file for sending");

    header_bytes.append(&mut file_bytes);

    stream.write_all(&header_bytes).expect("Could not send request header");
    Ok(())
}
