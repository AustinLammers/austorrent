use std::{env, io};
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::thread::{spawn, JoinHandle};
use crate::file_transfer::{read_config_from_file, Config, listen_for_connections};
use crate::udp_peer_discovery::{get_new_peer_list, Peer};

pub mod file_transfer;
mod udp_peer_discovery;

const WELCOME_BANNER: &str =
    " █████╗ ██╗   ██╗███████╗████████╗ ██████╗ ██████╗ ██████╗ ███████╗███╗   ██╗████████╗
██╔══██╗██║   ██║██╔════╝╚══██╔══╝██╔═══██╗██╔══██╗██╔══██╗██╔════╝████╗  ██║╚══██╔══╝
███████║██║   ██║███████╗   ██║   ██║   ██║██████╔╝██████╔╝█████╗  ██╔██╗ ██║   ██║
██╔══██║██║   ██║╚════██║   ██║   ██║   ██║██╔══██╗██╔══██╗██╔══╝  ██║╚██╗██║   ██║
██║  ██║╚██████╔╝███████║   ██║   ╚██████╔╝██║  ██║██║  ██║███████╗██║ ╚████║   ██║
╚═╝  ╚═╝ ╚═════╝ ╚══════╝   ╚═╝    ╚═════╝ ╚═╝  ╚═╝╚═╝  ╚═╝╚══════╝╚═╝  ╚═══╝   ╚═╝
                                                                                     ";
fn main() -> Result<(), u32> {
    let args: Vec<String> = env::args().collect();
    if let Err(e) = run(&args) {
        println!("{}", e);
    }
    Ok(())
}

fn run(args: &[String]) -> Result<(), String> {

    let configuration =
        match read_config_from_file() {
            Ok(c) => c,
            Err(e) => return Err(e)
        };

    let thread_list: Vec<JoinHandle<()>> = Vec::new();

    let config_copy = configuration.clone();
    let listener_thread =  spawn( move || {
        listen_for_connections(&config_copy).expect("Could not listen for connections");
    });

    let peer_list = get_new_peer_list(configuration.my_port(), configuration.search_period());

    println!("{}", WELCOME_BANNER);
    println!("exposing files in directory: {}", configuration.source_dir().to_str().unwrap());
    println!("requested files will be downloaded to: {}", configuration.download_dir().to_str().unwrap());

    loop{
        match prompt_and_parse_command(&configuration, peer_list.clone()) {
            Ok(_) => (),
            Err(e) => break
        };
    }

    listener_thread.join().expect("Could not join thread");
    for thread in thread_list {
        thread.join().expect("Could not join thread");
    }

    Ok(())
}

fn prompt_and_parse_command(config: &Config, peer_list: Arc<Mutex<Vec<Peer>>>) -> Result<(), String> {
    let mut input: String = String::new();

    print!("$> ");
    io::stdout().flush().unwrap();

    let _ = io::stdin().read_line(&mut input).expect("could not read command");

    let tokens: Vec<&str> = input.trim().split_whitespace().collect();

    match tokens[0] {
        "list" => { list(tokens[1..].to_vec(), peer_list.clone()) },
        "req" => { request_file(tokens[1..].to_vec(), config) },
        "exit" => {
            Err("Exiting".to_string())
        },
        _ => {
            println!("Unknown command: {}", tokens[0]);
            Ok(())
        }
    }
}

fn list(args: Vec<&str>, peer_list: Arc<Mutex<Vec<Peer>>>) -> Result<(), String> {
    if args.len() < 1 {
        println!("Usage: list <files|peers>");
        return Ok(());
    }

    match args[0].trim() {
        "files" => {
            list_files(peer_list.clone());
        },
        "peers" => {
            list_peers(peer_list.clone());
        },
        _ => {
            println!("Usage: list <files|peers>");
            return Ok(());
        }
    }

    Ok(())
}

fn request_file(args: Vec<&str>, config: &Config) -> Result<(), String> {
    if args.len() < 1 {
        println!("Usage: req <filename>");
        return Ok(());
    }

    file_transfer::get_file(args[0].to_string(), args[1].to_string(), config)
}


fn list_files(peer_list: Arc<Mutex<Vec<Peer>>>) {

}

fn list_peers(peer_list: Arc<Mutex<Vec<Peer>>>) {

    let list = peer_list.lock().unwrap();
    if list.len() == 0 {
        println!("No peers found on this network");
        return;
    }
    println!("Available peers:");
    for peer in list.iter() {
        println!("{} at address '{}:{}'", peer.name(), peer.ip(), peer.port());
    }
}


