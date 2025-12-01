use bincode::config::{BigEndian, Configuration, Fixint};
use bincode::{Decode, Encode};
use serde::{Deserialize, Serialize};
use std::cmp::PartialEq;
use std::fs::{read_dir, File, ReadDir};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::thread::spawn;
use std::time::Duration;
use std::{fs, io};
use std::fmt::format;

const DEFAULT_SEARCH_PERIOD: u32 = 30;
const FILE_CHUNK_SIZE: usize = 4096;
pub const DEFAULT_PORT: u16 = 8000;
pub const TRANSFER_HEADER_MAX_SIZE: usize = 128;
pub const END_OF_HEADER_SYNC: &[u8] = &[0x1a, 0xcf, 0xfc, 0x1d];
pub const END_OF_HEADER_SYNC_SIZE: usize = 4;
pub const END_OF_HEADER_WORD: u32 = ((END_OF_HEADER_SYNC[0] as u32) << 24)
    | ((END_OF_HEADER_SYNC[1] as u32) << 16)
    | ((END_OF_HEADER_SYNC[2] as u32) << 8)
    | (END_OF_HEADER_SYNC[3] as u32);

#[derive(Serialize, Deserialize, Encode, Decode, PartialEq, Eq)]

enum OPCODE {
    REQ,
    RES,
    LST,
    LSTRES,
    NOTFOUND,
}

#[derive(Serialize, Deserialize, Encode, Decode)]
struct TransferHeader {
    filename: String,
    file_length: usize,
    opcode: OPCODE,
}

impl TransferHeader {
    pub fn new(filename: &String, file_length: usize, opcode: OPCODE) -> Result<Self, String> {


        Ok(TransferHeader {
            filename: filename.to_string(),
            file_length,
            opcode,
        })
    }
}

#[derive(Debug)]
pub struct Config {
    source_dir: PathBuf,
    download_dir: PathBuf,
    search_period: u32,
    my_port: u16,
}

impl Config {
    pub fn clone(&self) -> Config {
        Config::new_with_paths(
            self.download_dir.clone(),
            self.source_dir.clone(),
            self.search_period.clone(),
            self.my_port.clone(),
        )
        .expect("could not create config from PathBufs")
    }

    pub fn new_with_paths(
        download_dir: PathBuf,
        source_dir: PathBuf,
        period: u32,
        my_portno: u16,
    ) -> Result<Config, String> {
        Ok(Config {
            source_dir,
            download_dir,
            search_period: period,
            my_port: my_portno,
        })
    }
    pub fn new_with_strings(
        download_dir: String,
        source_dir: String,
        period: u32,
        my_portno: u16,
    ) -> Result<Config, String> {
        let download_path = PathBuf::from(&download_dir);
        let source_path = PathBuf::from(&source_dir);

        if download_path.exists() && (source_dir == "" || source_path.exists()) {
            dbg!(&download_path);
            dbg!(&source_path);
            Ok(Config {
                source_dir: source_path,
                download_dir: download_path,
                search_period: period,
                my_port: my_portno,
            })
        } else {
            Err(String::from(
                "One or more of the specified paths do not exist",
            ))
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

    pub fn my_port(&self) -> u16 {
        self.my_port
    }
}

pub fn read_config_from_file() -> Result<Config, String> {
    let config_file_contents = match fs::read_to_string("./config.txt") {
        Ok(file) => file,
        Err(_) => return Err(String::from("File not found")),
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
            "source_dir" => {
                source_dir = value;
            }
            "download_dir" => {
                download_dir = value;
            }
            "search_period" => {
                search_period = value.parse::<u32>().unwrap_or(DEFAULT_SEARCH_PERIOD);
            }
            "my_port" => {
                my_portno = value.parse::<u16>().unwrap_or(DEFAULT_PORT);
            }
            _ => println!("Unkown key '{key}' with value '{value}' in config file"),
        };
    }

    let config = match Config::new_with_strings(
        String::from(download_dir),
        String::from(source_dir),
        search_period,
        my_portno,
    ) {
        Ok(conf) => conf,
        Err(err) => return Err(err),
    };

    dbg!(&config);

    Ok(config)
}

pub fn listen_for_connections(config: &Config) -> Result<(), String> {
    let port = config.my_port();
    let listener = match TcpListener::bind(format!("0.0.0.0:{port}")) {
        Ok(l) => l,
        Err(e) => {
            return Err(String::from(format!(
                "Error creating TCP listener: {}",
                e.to_string()
            )));
        }
    };

    let bound_addr = listener.local_addr().expect("could not get local address");
    //dbg!(&bound_addr);

    loop {
        let (stream, _addr): (TcpStream, SocketAddr) = match listener.accept() {
            Ok(c) => c,
            Err(e) => {
                return Err(format!(
                    "could not accept incoming connection: {}",
                    e.to_string()
                ));
            }
        };

        let config_copy = config.clone();
        let new_thread = spawn(move || handle_connection(stream, &config_copy));
    }
}

//consume the stream
fn handle_connection(mut stream: TcpStream, config: &Config) {
    let mut header_bytes: Vec<u8> = vec![0; TRANSFER_HEADER_MAX_SIZE];
    stream
        .read(&mut header_bytes[..])
        .expect("could not read initial header");
    let trans_config = bincode::config::standard()
        .with_big_endian()
        .with_fixed_int_encoding();

    let header = decode_header(&header_bytes[..], &trans_config);

    if (header.opcode == OPCODE::REQ) {
        if let Err(_) = send_file(&mut stream, header.filename, config){
            println!("An error occurred sending a requested file to {}", stream.peer_addr().unwrap());
        }

    }
    else if header.opcode == OPCODE::LST {
        if let Err(_) = send_file_list(&mut stream, &config){
            println!("An error occurred sending the file list to {}", stream.peer_addr().unwrap());
        }
    }

    println!("Connection with {} closed.", stream.peer_addr().unwrap());
}

fn find_eoh(buf: &[u8]) -> Result<usize, String> {
    if let Some(index) = buf
        .windows(END_OF_HEADER_SYNC_SIZE)
        .position(|window| window == END_OF_HEADER_SYNC)
    {
        Ok(index)
    } else {
        Err(String::from("Does not conatin EOH"))
    }
}

pub fn get_file(
    filename: String,
    from_ip: String,
    from_port: u16,
    config: &Config,
) -> Result<(), String> {
    let sock_addr = SocketAddr::new(from_ip.parse().unwrap(), from_port);

    let header =
        TransferHeader::new(&filename, 0, OPCODE::REQ).expect("Could not create transfer header");

    let mut stream = match TcpStream::connect(sock_addr) {
        Ok(s) => s,
        Err(e) => {
            println!("Could not connect to client: {}", e.to_string());
            return Err(String::from("Could not connect to client"));
        }
    };

    stream
        .set_read_timeout(Some(Duration::from_millis(1000)))
        .expect("Could not set read timeout");

    let trans_config = bincode::config::standard()
        .with_big_endian()
        .with_fixed_int_encoding();

    let bytes =
        bincode::encode_to_vec(&header, trans_config).expect("Could not encode request header");

    stream
        .write_all(&bytes)
        .expect("Could not send request header");

    let mut recv_buf: Vec<u8> = vec![0; TRANSFER_HEADER_MAX_SIZE];
    //let mut header_reader = (&mut stream).take(TRANSFER_HEADER_MAX_SIZE as u64);

    let mut total_bytes_read = 0;
    let mut bytes_read = 0;
    while (total_bytes_read < TRANSFER_HEADER_MAX_SIZE && bytes_read > 0) || total_bytes_read == 0 {
        total_bytes_read = match stream.read(&mut recv_buf[total_bytes_read..]) {
            Ok(n) => {
                bytes_read = n;
                total_bytes_read + n
            }
            Err(e) => {
                if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut {
                    bytes_read = 0;
                    continue;
                }

                return Err(format!("Could not read header: {}", e.to_string()));
            }
        }
    }

    let eoh_idx = find_eoh(&recv_buf).expect("Could not find EOH");

    let eoh_idx = eoh_idx + END_OF_HEADER_SYNC_SIZE;

    let recv_header = decode_header(&recv_buf[..eoh_idx], &trans_config);
    if recv_header.opcode != OPCODE::RES {
        return Err("Server Error recieved".to_string());
    }

    let filepath = PathBuf::from(format!(
        "{}\\{}",
        config
            .download_dir()
            .to_str()
            .expect("could not get source path string"),
        filename
    ));
    let file_handle = File::create(PathBuf::from(&filepath)).expect("Could not open file");

    write_file_from_stream(&recv_header, &recv_buf[eoh_idx..], file_handle, &mut stream);

    Ok(())
}

fn write_file_from_stream(
    header: &TransferHeader,
    buffer: &[u8],
    mut file: File,
    stream: &mut TcpStream,
) {
    let mut buf: Vec<u8> = Vec::from(buffer);
    buf.resize(FILE_CHUNK_SIZE, 0);

    let mut num_read = buffer.len();
    let mut total_bytes_read = num_read;

    while num_read > 0 {
        file.write(&buf[..num_read])
            .expect("Could not write to file");

        match stream.read(&mut *buf) {
            Ok(n) => {
                num_read = n;
                total_bytes_read += n
            }
            Err(e) => {
                if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut {
                    num_read = 0;
                    continue;
                }

                println!("Could not read stream");
                break;
            }
        }
    }
}

fn decode_header(buf: &[u8], trans_config: &Configuration<BigEndian, Fixint>) -> TransferHeader {
    let header = bincode::decode_from_slice(&buf[..], *trans_config).expect("bad header");
    header.0
}

pub fn send_file(stream: &mut TcpStream, filename: String, config: &Config) -> Result<(), String> {
    let trans_config = bincode::config::standard()
        .with_big_endian()
        .with_fixed_int_encoding();

    let filepath = PathBuf::from(format!(
        "{}\\{}",
        config
            .source_dir()
            .to_str()
            .expect("could not get source path string"),
        filename
    ));

    let mut file = File::open(PathBuf::from(&filepath)).expect("Could not open file");
    let file_meta = file.metadata().expect("Could not get file metadata");
    let file_len: usize = file_meta.len() as usize;

    let header = TransferHeader::new(&filename, file_len, OPCODE::RES)
        .expect("Could not create transfer header");
    let mut header_bytes =
        bincode::encode_to_vec(&header, trans_config).expect("Could not encode response header");

    header_bytes.append(&mut Vec::from(END_OF_HEADER_SYNC));

    stream
        .write_all(&header_bytes)
        .expect("Could not send request header");

    let mut file_bytes: Vec<u8> = vec![0; FILE_CHUNK_SIZE];
    let mut num_read = file.read(&mut *file_bytes).expect("Could not read file");

    while num_read > 0 {
        stream
            .write(&file_bytes[..num_read])
            .expect("Could not write to file");

        num_read = file.read(&mut *file_bytes).expect("Could not read file");
    }

    let mut bytes: Vec<u8> = vec![0; TRANSFER_HEADER_MAX_SIZE];

    while stream.read(&mut *bytes).unwrap() != 0 { // wait for connection to close
    }

    Ok(())
}

pub fn get_file_list_from(from_ip: &String, from_port: u16, config: &Config, ) -> Result<Vec<String>, String> {
    // can be made DRY with get_file
    let sock_addr = SocketAddr::new(from_ip.parse().unwrap(), from_port);

    let header = TransferHeader::new(&String::from(""), 0, OPCODE::LST)
        .expect("Could not create transfer header");

    let mut stream = match TcpStream::connect(sock_addr) {
        Ok(s) => s,
        Err(e) => {
            println!("Could not connect to client: {}", e.to_string());
            return Err(String::from("Could not connect to client"));
        }
    };

    stream
        .set_read_timeout(Some(Duration::from_millis(1000)))
        .expect("Could not set read timeout");

    let trans_config = bincode::config::standard()
        .with_big_endian()
        .with_fixed_int_encoding();

    let bytes =
        bincode::encode_to_vec(&header, trans_config).expect("Could not encode request header");

    stream
        .write_all(&bytes)
        .expect("Could not send request header");

    let mut recv_buf: Vec<u8> = vec![0; TRANSFER_HEADER_MAX_SIZE];
    //let mut header_reader = (&mut stream).take(TRANSFER_HEADER_MAX_SIZE as u64);

    let mut total_bytes_read = 0;
    let mut bytes_read = 0;
    while (total_bytes_read < TRANSFER_HEADER_MAX_SIZE && bytes_read > 0) || total_bytes_read == 0 {
        total_bytes_read = match stream.read(&mut recv_buf[total_bytes_read..]) {
            Ok(n) => {
                bytes_read = n;
                total_bytes_read + n
            }
            Err(e) => {
                if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut {
                    bytes_read = 0;
                    continue;
                }

                return Err(format!("Could not read header: {}", e.to_string()));
            }
        }
    }

    let eoh_idx = find_eoh(&recv_buf).expect("Could not find EOH");

    let eoh_idx = eoh_idx + END_OF_HEADER_SYNC_SIZE;

    let recv_header = decode_header(&recv_buf[..eoh_idx], &trans_config);
    if recv_header.opcode != OPCODE::LSTRES {
        return Err("Server Error recieved".to_string());
    }

    Ok(proc_list_response(stream, &recv_buf[eoh_idx..]))
}

fn proc_list_response(mut stream: TcpStream, response: &[u8]) -> Vec<String> {
    let mut buf: Vec<u8> = Vec::from(response);
    buf.resize(FILE_CHUNK_SIZE, 0);

    let mut num_read = response.len();
    let mut total_bytes_read = num_read;

    while num_read > 0 {
        match stream.read(&mut buf[total_bytes_read..]) {
            Ok(n) => {
                num_read = n;
                total_bytes_read += n
            }
            Err(e) => {
                if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut {
                    num_read = 0;
                    continue;
                }

                println!("Could not read stream");
                break;
            }
        }

        buf.resize(buf.len() + FILE_CHUNK_SIZE, 0);
    }

    let end_resp_idx = find_eoh(&buf).expect("Could not find End of response");
    let end_resp_idx = end_resp_idx + END_OF_HEADER_SYNC_SIZE;
    buf.resize(end_resp_idx, 0);

    let file_resp_string = String::from_utf8_lossy(&buf).into_owned();
    let file_list = file_resp_string.split(",").collect::<Vec<&str>>();
    file_list.into_iter().map(|s| s.to_string()).collect()
}

pub fn send_file_list(stream: &mut TcpStream, config: &Config) -> Result<(), String> {
    let trans_config = bincode::config::standard()
        .with_big_endian()
        .with_fixed_int_encoding();

    let header = TransferHeader::new(&String::from(""), 0, OPCODE::LSTRES)
        .expect("Could not create transfer header");
    let mut header_bytes =
        bincode::encode_to_vec(&header, trans_config).expect("Could not encode response header");

    header_bytes.append(&mut Vec::from(END_OF_HEADER_SYNC));

    stream
        .write_all(&header_bytes)
        .expect("Could not send list response header");

    let mut list_string = String::new();
    let dir_iter = read_dir(&config.source_dir).expect("Could not read directory");
    for directory in dir_iter {
       match directory {
           Ok(dir_entry) => {
               list_string.push_str(&*format!("{},", dir_entry.file_name().into_string().unwrap()));
           }
           Err(_) => {}
       }
    }

    // todo: make this a constant/globally configurable somehow
    let trans_config =  bincode::config::standard().with_big_endian().with_fixed_int_encoding();
    let mut list_bytes: Vec<u8> = bincode::encode_to_vec(&list_string, trans_config).expect("Could not encode list response");
    list_bytes.append(&mut Vec::from(END_OF_HEADER_SYNC));

    stream
        .write_all(&list_bytes)
        .expect("Could not send list response header");

    let mut bytes: Vec<u8> = vec![0; TRANSFER_HEADER_MAX_SIZE];

    while stream.read(&mut *bytes).unwrap() != 0 { // wait for connection to close
    }

    Ok(())
}
