use std::{collections::HashMap, process::Command};

#[derive(Debug)]
pub struct MediaTypes {
    pub video: bool,
    pub audio: bool,
    pub data: bool,
    pub subtitle: bool,
    pub attachment: bool,
}

#[derive(Debug)]
pub struct Device {
    pub default: bool,
    pub name: String,
    pub description: String,
    pub media_types: MediaTypes,
}

impl Device {
    fn read_line(line: &str) -> Option<Self> {
        let (line, default) = if let Some(line) = line.strip_prefix("  ") {
            (line, false)
        } else if let Some(line) = line.strip_prefix("* ") {
            (line, true)
        } else {
            return None;
        };

        let (name, line) = line.split_once(" [")?;
        let (description, line) = line.split_once("] (")?;
        let line = line.strip_suffix(")")?;

        let mut media_types = MediaTypes {
            video: false,
            audio: false,
            data: false,
            subtitle: false,
            attachment: false,
        };
        for m_type in line.split(", ") {
            match m_type {
                "video" => media_types.video = true,
                "audio" => media_types.audio = true,
                "data" => media_types.data = true,
                "subtitle" => media_types.subtitle = true,
                "attachment" => media_types.attachment = true,
                _ => {}
            }
        }

        Some(Self {
            default,
            name: name.to_owned(),
            description: description.to_owned(),
            media_types,
        })
    }
}

fn get_sources(input: String) -> HashMap<String, Vec<Device>> {
    let mut result = HashMap::new();
    let mut current: Option<(String, Vec<Device>)> = None;

    for line in input.lines() {
        if let Some(name) = line
            .strip_prefix("Auto-detected sources for ")
            .and_then(|x| x.strip_suffix(":"))
        {
            if let Some(current) = current {
                result.insert(current.0, current.1);
            }

            current = Some((
                name.split(",").next().unwrap_or(name).to_owned(),
                Vec::new(),
            ));
            continue;
        }

        if let Some(device) = Device::read_line(line)
            && let Some(current) = &mut current
        {
            current.1.push(device);
        }
    }

    if let Some(current) = current {
        result.insert(current.0, current.1);
    }

    result
}

pub fn get_sources_2() -> HashMap<String, Vec<Device>> {
    let command = Command::new("ffmpeg")
        .arg("-hide_banner")
        .arg("-sources")
        .output()
        .unwrap()
        .stdout;
    let command = String::from_utf8(command).unwrap();

    get_sources(command)
}
