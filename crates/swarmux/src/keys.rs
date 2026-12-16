//! Translate key presses into the bytes a terminal would send to a program.

use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

/// Bytes for `key`, or `None` if it has no terminal encoding (or is a key release).
///
/// `application_cursor` is the pane's DECCKM mode, which changes how unmodified
/// arrow keys are sent.
pub fn encode_key(key: KeyEvent, application_cursor: bool) -> Option<Vec<u8>> {
    if key.kind == KeyEventKind::Release {
        return None;
    }
    let mods = key.modifiers;
    let ctrl = mods.contains(KeyModifiers::CONTROL);
    let alt = mods.contains(KeyModifiers::ALT);
    let shift = mods.contains(KeyModifiers::SHIFT);
    // xterm's modifier parameter: 1 + shift(1) + alt(2) + ctrl(4).
    let modifier = 1 + u8::from(shift) + 2 * u8::from(alt) + 4 * u8::from(ctrl);

    let csi_letter = |letter: char| {
        if modifier > 1 {
            format!("\x1b[1;{modifier}{letter}").into_bytes()
        } else if application_cursor {
            format!("\x1bO{letter}").into_bytes()
        } else {
            format!("\x1b[{letter}").into_bytes()
        }
    };
    let csi_tilde = |code: u8| {
        if modifier > 1 {
            format!("\x1b[{code};{modifier}~").into_bytes()
        } else {
            format!("\x1b[{code}~").into_bytes()
        }
    };
    // Alt sends the plain encoding prefixed with ESC.
    let with_alt = |mut bytes: Vec<u8>| {
        if alt {
            bytes.insert(0, 0x1b);
        }
        bytes
    };

    Some(match key.code {
        KeyCode::Char(c) if ctrl => {
            let byte = match c.to_ascii_lowercase() {
                c @ 'a'..='z' => c as u8 - b'a' + 1,
                '@' | ' ' | '2' => 0x00,
                '[' | '3' => 0x1b,
                '\\' | '4' => 0x1c,
                ']' | '5' => 0x1d,
                '^' | '6' => 0x1e,
                '_' | '7' | '/' => 0x1f,
                '?' | '8' => 0x7f,
                _ => return None,
            };
            with_alt(vec![byte])
        }
        KeyCode::Char(c) => with_alt(c.to_string().into_bytes()),
        KeyCode::Enter => with_alt(vec![b'\r']),
        KeyCode::Tab => with_alt(vec![b'\t']),
        KeyCode::BackTab => b"\x1b[Z".to_vec(),
        KeyCode::Backspace => with_alt(vec![if ctrl { 0x08 } else { 0x7f }]),
        KeyCode::Esc => with_alt(vec![0x1b]),
        KeyCode::Up => csi_letter('A'),
        KeyCode::Down => csi_letter('B'),
        KeyCode::Right => csi_letter('C'),
        KeyCode::Left => csi_letter('D'),
        KeyCode::Home => csi_letter('H'),
        KeyCode::End => csi_letter('F'),
        KeyCode::Insert => csi_tilde(2),
        KeyCode::Delete => csi_tilde(3),
        KeyCode::PageUp => csi_tilde(5),
        KeyCode::PageDown => csi_tilde(6),
        KeyCode::F(n @ 1..=4) => {
            let letter = (b'P' + n - 1) as char;
            if modifier > 1 {
                format!("\x1b[1;{modifier}{letter}").into_bytes()
            } else {
                format!("\x1bO{letter}").into_bytes()
            }
        }
        KeyCode::F(n @ 5..=12) => csi_tilde([15, 17, 18, 19, 20, 21, 23, 24][usize::from(n) - 5]),
        _ => return None,
    })
}

/// Bytes for pasted text, wrapped if the program asked for bracketed paste.
pub fn encode_paste(text: &str, bracketed: bool) -> Vec<u8> {
    if bracketed {
        format!("\x1b[200~{text}\x1b[201~").into_bytes()
    } else {
        // Without bracketing, a terminal sends Enter as carriage return.
        text.replace("\r\n", "\r").replace('\n', "\r").into_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enc(code: KeyCode, mods: KeyModifiers) -> Option<Vec<u8>> {
        encode_key(KeyEvent::new(code, mods), false)
    }

    #[test]
    fn printable_and_control_characters() {
        assert_eq!(enc(KeyCode::Char('a'), KeyModifiers::NONE).unwrap(), b"a");
        assert_eq!(enc(KeyCode::Char('é'), KeyModifiers::NONE).unwrap(), "é".as_bytes());
        assert_eq!(enc(KeyCode::Char('A'), KeyModifiers::SHIFT).unwrap(), b"A");
        assert_eq!(enc(KeyCode::Char('c'), KeyModifiers::CONTROL).unwrap(), [0x03]);
        assert_eq!(
            enc(KeyCode::Char('C'), KeyModifiers::CONTROL | KeyModifiers::SHIFT).unwrap(),
            [0x03]
        );
        assert_eq!(enc(KeyCode::Char('['), KeyModifiers::CONTROL).unwrap(), [0x1b]);
        assert_eq!(enc(KeyCode::Char(' '), KeyModifiers::CONTROL).unwrap(), [0x00]);
        assert_eq!(enc(KeyCode::Char('x'), KeyModifiers::ALT).unwrap(), b"\x1bx");
        assert_eq!(enc(KeyCode::Enter, KeyModifiers::NONE).unwrap(), b"\r");
        assert_eq!(enc(KeyCode::Backspace, KeyModifiers::NONE).unwrap(), [0x7f]);
        assert_eq!(enc(KeyCode::BackTab, KeyModifiers::SHIFT).unwrap(), b"\x1b[Z");
    }

    #[test]
    fn cursor_keys_follow_application_mode_and_modifiers() {
        let up = KeyEvent::new(KeyCode::Up, KeyModifiers::NONE);
        assert_eq!(encode_key(up, false).unwrap(), b"\x1b[A");
        assert_eq!(encode_key(up, true).unwrap(), b"\x1bOA");
        let ctrl_right = KeyEvent::new(KeyCode::Right, KeyModifiers::CONTROL);
        assert_eq!(encode_key(ctrl_right, true).unwrap(), b"\x1b[1;5C");
        assert_eq!(enc(KeyCode::Delete, KeyModifiers::NONE).unwrap(), b"\x1b[3~");
        assert_eq!(enc(KeyCode::PageUp, KeyModifiers::SHIFT).unwrap(), b"\x1b[5;2~");
        assert_eq!(enc(KeyCode::F(1), KeyModifiers::NONE).unwrap(), b"\x1bOP");
        assert_eq!(enc(KeyCode::F(5), KeyModifiers::NONE).unwrap(), b"\x1b[15~");
        assert_eq!(enc(KeyCode::F(12), KeyModifiers::NONE).unwrap(), b"\x1b[24~");
    }

    #[test]
    fn releases_and_unencodable_keys_send_nothing() {
        let mut release = KeyEvent::new(KeyCode::Char('a'), KeyModifiers::NONE);
        release.kind = KeyEventKind::Release;
        assert_eq!(encode_key(release, false), None);
        assert_eq!(enc(KeyCode::CapsLock, KeyModifiers::NONE), None);
    }

    #[test]
    fn paste_is_bracketed_only_on_request() {
        assert_eq!(encode_paste("a\nb", true), b"\x1b[200~a\nb\x1b[201~");
        assert_eq!(encode_paste("a\r\nb\n", false), b"a\rb\r");
    }
}
