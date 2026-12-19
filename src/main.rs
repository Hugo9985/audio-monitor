//! Audio Monitor — routage audio temps réel ultra-léger (carte d'acquisition -> casque/HP).
//!
//! Architecture :
//! - Moteur audio : WASAPI natif `IAudioClient3` (mode partagé à période minimale, ~3 ms au
//!   lieu de 10 ms) dans deux threads pilotés par événement, en priorité MMCSS « Pro Audio ».
//!   Repli automatique sur cpal (WASAPI classique) si le pilote ou le format ne le permet pas.
//! - Entrée : convertit n'importe quel format -> f32 stéréo entrelacé, pousse dans un ring
//!   buffer SPSC lock-free. Aucune allocation, aucun verrou.
//! - Sortie : lit le ring buffer via un rééchantillonneur sinc fenêtré (Kaiser) à ratio
//!   variable : bande plate jusqu'à 20 kHz, SNR > 99 dB, anti-repliement intégré. Le ratio
//!   est corrigé en continu (régulateur PI sur le remplissage) pour compenser la dérive
//!   d'horloge entre les deux cartes ET convertir les fréquences (44,1/48/96 kHz…).
//!   Volume lissé (anti-zipper), soft-clip tanh au-delà de 100 %, VU-mètre via atomiques.
//! - Thread UI (eframe/egui) : ne communique avec l'audio que par des atomiques.
//!   Rafraîchissement à ~25 FPS uniquement si le routage tourne ET que la fenêtre est visible.

#![windows_subsystem = "windows"]

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use cpal::{BufferSize, ErrorKind, FromSample, SampleFormat, SizedSample, StreamConfig, SupportedBufferSize};
use eframe::egui;
use global_hotkey::hotkey::{Code, HotKey, Modifiers};
use global_hotkey::{GlobalHotKeyEvent, GlobalHotKeyManager, HotKeyState};
use ringbuf::traits::{Consumer, Observer, Producer, Split};
use ringbuf::{HeapCons, HeapProd, HeapRb};
use serde::{Deserialize, Serialize};

const APP_NAME: &str = "Audio Monitor";
const CONFIG_FILE: &str = "audio_monitor_config.json";
const MAX_VOLUME_PCT: f32 = 150.0;
const UI_FRAME: Duration = Duration::from_millis(40); // ~25 FPS
const RING_SECONDS: f64 = 0.5;
const INPUT_CHUNK_FRAMES: usize = 256;

// ============================================================================
// Paramètres persistants
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum LatencyPreset {
    UltraLow,
    Low,
    Balanced,
    Stable,
}

impl LatencyPreset {
    const ALL: [LatencyPreset; 4] = [Self::UltraLow, Self::Low, Self::Balanced, Self::Stable];

    fn label(self) -> &'static str {
        match self {
            Self::UltraLow => "Ultra-Faible",
            Self::Low => "Faible",
            Self::Balanced => "Équilibré",
            Self::Stable => "Stable",
        }
    }

    /// Cible de remplissage du ring buffer (ms).
    fn target_ms(self) -> f64 {
        match self {
            Self::UltraLow => 4.0,
            Self::Low => 10.0,
            Self::Balanced => 20.0,
            Self::Stable => 45.0,
        }
    }

    /// Taille de buffer matériel demandée (frames). `None` = défaut du pilote.
    fn hw_buffer_frames(self) -> Option<u32> {
        match self {
            Self::UltraLow => Some(128),
            Self::Low => Some(256),
            Self::Balanced => Some(480),
            Self::Stable => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum HotkeyKey {
    F1,
    F2,
    F3,
    F4,
    F5,
    F6,
    F7,
    F8,
    F9,
    F10,
    F11,
    F12,
    Pause,
    ScrollLock,
    Insert,
    Home,
    End,
}

impl HotkeyKey {
    const ALL: [HotkeyKey; 17] = [
        Self::F1,
        Self::F2,
        Self::F3,
        Self::F4,
        Self::F5,
        Self::F6,
        Self::F7,
        Self::F8,
        Self::F9,
        Self::F10,
        Self::F11,
        Self::F12,
        Self::Pause,
        Self::ScrollLock,
        Self::Insert,
        Self::Home,
        Self::End,
    ];

    fn code(self) -> Code {
        match self {
            Self::F1 => Code::F1,
            Self::F2 => Code::F2,
            Self::F3 => Code::F3,
            Self::F4 => Code::F4,
            Self::F5 => Code::F5,
            Self::F6 => Code::F6,
            Self::F7 => Code::F7,
            Self::F8 => Code::F8,
            Self::F9 => Code::F9,
            Self::F10 => Code::F10,
            Self::F11 => Code::F11,
            Self::F12 => Code::F12,
            Self::Pause => Code::Pause,
            Self::ScrollLock => Code::ScrollLock,
            Self::Insert => Code::Insert,
            Self::Home => Code::Home,
            Self::End => Code::End,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::F1 => "F1",
            Self::F2 => "F2",
            Self::F3 => "F3",
            Self::F4 => "F4",
            Self::F5 => "F5",
            Self::F6 => "F6",
            Self::F7 => "F7",
            Self::F8 => "F8",
            Self::F9 => "F9",
            Self::F10 => "F10",
            Self::F11 => "F11",
            Self::F12 => "F12",
            Self::Pause => "Pause",
            Self::ScrollLock => "Arrêt défil",
            Self::Insert => "Inser",
            Self::Home => "Début",
            Self::End => "Fin",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum ThemeChoice {
    System,
    Dark,
    Light,
}

impl ThemeChoice {
    const ALL: [ThemeChoice; 3] = [Self::System, Self::Dark, Self::Light];
    fn label(self) -> &'static str {
        match self {
            Self::System => "Système",
            Self::Dark => "Sombre",
            Self::Light => "Clair",
        }
    }
    fn preference(self) -> egui::ThemePreference {
        match self {
            Self::System => egui::ThemePreference::System,
            Self::Dark => egui::ThemePreference::Dark,
            Self::Light => egui::ThemePreference::Light,
        }
    }
}

fn window_level(on_top: bool) -> egui::WindowLevel {
    if on_top {
        egui::WindowLevel::AlwaysOnTop
    } else {
        egui::WindowLevel::Normal
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct Settings {
    /// `None` = périphérique par défaut du système.
    input_device: Option<String>,
    output_device: Option<String>,
    volume_pct: f32,
    muted: bool,
    preset: LatencyPreset,
    auto_start: bool,
    hotkey_enabled: bool,
    hotkey_key: HotkeyKey,
    hotkey_ctrl: bool,
    hotkey_alt: bool,
    hotkey_shift: bool,
    theme: ThemeChoice,
    always_on_top: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            input_device: None,
            output_device: None,
            volume_pct: 100.0,
            muted: false,
            preset: LatencyPreset::Low,
            auto_start: false,
            hotkey_enabled: true,
            hotkey_key: HotkeyKey::F9,
            hotkey_ctrl: false,
            hotkey_alt: false,
            hotkey_shift: false,
            theme: ThemeChoice::System,
            always_on_top: false,
        }
    }
}

impl Settings {
    fn sanitize(&mut self) {
        if !self.volume_pct.is_finite() {
            self.volume_pct = 100.0;
        }
        self.volume_pct = self.volume_pct.clamp(0.0, MAX_VOLUME_PCT);
    }

    fn hotkey(&self) -> HotKey {
        let mut mods = Modifiers::empty();
        if self.hotkey_ctrl {
            mods |= Modifiers::CONTROL;
        }
        if self.hotkey_alt {
            mods |= Modifiers::ALT;
        }
        if self.hotkey_shift {
            mods |= Modifiers::SHIFT;
        }
        HotKey::new(Some(mods), self.hotkey_key.code())
    }

    fn hotkey_label(&self) -> String {
        let mut s = String::new();
        if self.hotkey_ctrl {
            s.push_str("Ctrl+");
        }
        if self.hotkey_alt {
            s.push_str("Alt+");
        }
        if self.hotkey_shift {
            s.push_str("Maj+");
        }
        s.push_str(self.hotkey_key.label());
        s
    }
}

/// Emplacements candidats : à côté de l'exécutable, puis %APPDATA%\AudioMonitor.
fn config_candidates() -> Vec<PathBuf> {
    let mut v = Vec::new();
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            v.push(dir.join(CONFIG_FILE));
        }
    }
    let appdata = std::env::var_os("APPDATA")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("XDG_CONFIG_HOME").map(PathBuf::from))
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")));
    if let Some(dir) = appdata {
        v.push(dir.join("AudioMonitor").join(CONFIG_FILE));
    }
    v
}

fn load_settings() -> (Settings, Option<PathBuf>) {
    for path in config_candidates() {
        if let Ok(text) = std::fs::read_to_string(&path) {
            if let Ok(mut s) = serde_json::from_str::<Settings>(&text) {
                s.sanitize();
                return (s, Some(path));
            }
        }
    }
    (Settings::default(), None)
}

fn write_atomic(path: &PathBuf, data: &str) -> std::io::Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, data)?;
    std::fs::rename(&tmp, path)
}

/// Sauvegarde ; renvoie le chemin réellement utilisé.
fn save_settings(s: &Settings, preferred: Option<&PathBuf>) -> Option<PathBuf> {
    let json = serde_json::to_string_pretty(s).ok()?;
    let mut paths: Vec<PathBuf> = Vec::new();
    if let Some(p) = preferred {
        paths.push(p.clone());
    }
    for p in config_candidates() {
        if !paths.contains(&p) {
            paths.push(p);
        }
    }
    paths.into_iter().find(|p| write_atomic(p, &json).is_ok())
}

// ============================================================================
// État partagé UI <-> audio (atomiques uniquement)
// ============================================================================

/// Contrôles utilisateur : survivent aux redémarrages du moteur, partagés avec le hotkey.
struct Controls {
    volume_bits: AtomicU32,
    muted: AtomicBool,
    hotkey_id: AtomicU32,
    hotkey_active: AtomicBool,
}

impl Controls {
    fn new(volume: f32, muted: bool) -> Self {
        Self {
            volume_bits: AtomicU32::new(volume.to_bits()),
            muted: AtomicBool::new(muted),
            hotkey_id: AtomicU32::new(0),
            hotkey_active: AtomicBool::new(false),
        }
    }
    fn set_volume(&self, v: f32) {
        self.volume_bits.store(v.to_bits(), Ordering::Relaxed);
    }
    fn volume(&self) -> f32 {
        f32::from_bits(self.volume_bits.load(Ordering::Relaxed))
    }
}

// Codes d'erreur de flux (première erreur gagnante).
const ERR_NONE: u8 = 0;
const ERR_IN_LOST: u8 = 1;
const ERR_IN_INVALIDATED: u8 = 2;
const ERR_IN_OTHER: u8 = 3;
const ERR_OUT_LOST: u8 = 11;
const ERR_OUT_INVALIDATED: u8 = 12;
const ERR_OUT_OTHER: u8 = 13;

/// Télémétrie d'une session de routage.
struct Telemetry {
    /// Horloge commune aux deux callbacks (QueryPerformanceCounter : non bloquant).
    epoch: Instant,
    /// Instant (ns depuis `epoch`) du dernier bloc reçu de l'entrée.
    last_in_ns: AtomicU64,
    error: AtomicU8,
    in_period: AtomicU32,
    out_period: AtomicU32,
    in_frames_total: AtomicU64,
    fill_frames: AtomicU32,
    target_frames: AtomicU32,
    peak_l: AtomicU32,
    peak_r: AtomicU32,
    clipped: AtomicBool,
    underruns: AtomicU64,
    overruns: AtomicU64,
    resyncs: AtomicU64,
    drift_ppm: AtomicI32,
}

impl Default for Telemetry {
    fn default() -> Self {
        Self {
            epoch: Instant::now(),
            last_in_ns: AtomicU64::new(0),
            error: AtomicU8::new(ERR_NONE),
            in_period: AtomicU32::new(0),
            out_period: AtomicU32::new(0),
            in_frames_total: AtomicU64::new(0),
            fill_frames: AtomicU32::new(0),
            target_frames: AtomicU32::new(0),
            peak_l: AtomicU32::new(0),
            peak_r: AtomicU32::new(0),
            clipped: AtomicBool::new(false),
            underruns: AtomicU64::new(0),
            overruns: AtomicU64::new(0),
            resyncs: AtomicU64::new(0),
            drift_ppm: AtomicI32::new(0),
        }
    }
}

impl Telemetry {
    #[inline(always)]
    fn now_ns(&self) -> u64 {
        self.epoch.elapsed().as_nanos() as u64
    }

    fn reset_counters(&self) {
        self.underruns.store(0, Ordering::Relaxed);
        self.overruns.store(0, Ordering::Relaxed);
        self.resyncs.store(0, Ordering::Relaxed);
    }
}

/// `fetch_max` sur les bits d'un f32 positif (l'ordre des bits = l'ordre des valeurs).
#[inline]
fn atomic_max_f32(a: &AtomicU32, v: f32) {
    if v.is_finite() && v > 0.0 {
        a.fetch_max(v.to_bits(), Ordering::Relaxed);
    }
}

// ============================================================================
// DSP (sans allocation)
// ============================================================================

/// Limiteur doux : transparent sous 0.8, saturation tanh au-dessus, jamais > 1.0.
#[inline(always)]
fn soft_clip(x: f32) -> f32 {
    const T: f32 = 0.8;
    let a = x.abs();
    if a <= T {
        x
    } else {
        let y = T + (1.0 - T) * ((a - T) / (1.0 - T)).tanh();
        y.copysign(x)
    }
}

/// Rééchantillonneur sinc fenêtré (Kaiser, β = 9, ~90 dB de réjection) à phases tabulées.
/// Réponse plate (±0,02 dB) jusqu'à 20 kHz à 44,1/48/96 kHz : contrairement à une interpolation
/// polynomiale, il n'atténue pas les aigus ni ne crée de repliement. Il sert aussi de filtre
/// anti-repliement quand on sous-échantillonne (96 → 48 kHz…). Table calculée une seule fois,
/// hors du thread audio.
const SINC_MIN_TAPS: usize = 32;
const SINC_MAX_TAPS: usize = 512;
const SINC_PHASES: usize = 256;

fn bessel_i0(x: f64) -> f64 {
    let y = x * x / 4.0;
    let mut sum = 1.0;
    let mut term = 1.0;
    for k in 1..64 {
        term *= y / (k * k) as f64;
        sum += term;
        if term < sum * 1e-15 {
            break;
        }
    }
    sum
}

struct SincTable {
    taps: usize,
    /// (SINC_PHASES + 1) lignes de `taps` coefficients.
    coefs: Vec<f32>,
}

impl SincTable {
    fn new(in_rate: f64, out_rate: f64) -> Self {
        // Bande passante plate jusqu'à 20 kHz (ou 90 % du Nyquist le plus bas s'il est inférieur),
        // atténuation complète avant le Nyquist le plus bas. Longueur du filtre adaptée à chaque
        // paire de fréquences : le minimum de calcul et de latence pour cette qualité.
        let nyq = 0.5 * in_rate.min(out_rate);
        let pass_edge = 20_000.0f64.min(0.9 * nyq);
        let transition = nyq - pass_edge;
        // Kaiser β = 9 : largeur de transition ≈ 5,71 · fs / N (marge de 20 %).
        let taps = ((7.0 * in_rate / transition).ceil() as usize).div_ceil(4) * 4;
        let taps = taps.clamp(SINC_MIN_TAPS, SINC_MAX_TAPS);
        let real_transition = 5.71 * in_rate / taps as f64;
        // Transition placée juste sous le Nyquist : la marge profite à la bande passante.
        let fc = ((nyq - 0.5 * real_transition).max(pass_edge + 0.5 * real_transition) / (0.5 * in_rate)).min(1.0);
        let half = taps as f64 / 2.0;
        let beta = 9.0;
        let i0_beta = bessel_i0(beta);
        let mut coefs = vec![0.0f32; (SINC_PHASES + 1) * taps];
        let mut row = vec![0.0f64; taps];
        for p in 0..=SINC_PHASES {
            let frac = p as f64 / SINC_PHASES as f64;
            let mut sum = 0.0;
            for (k, c) in row.iter_mut().enumerate() {
                // Écart (en échantillons d'entrée) entre l'échantillon k et l'instant de sortie.
                let x = k as f64 - (half - 1.0) - frac;
                let sinc = if x.abs() < 1e-12 {
                    fc
                } else {
                    (std::f64::consts::PI * fc * x).sin() / (std::f64::consts::PI * x)
                };
                let r = x / half;
                let w = if r.abs() >= 1.0 { 0.0 } else { bessel_i0(beta * (1.0 - r * r).sqrt()) / i0_beta };
                *c = sinc * w;
                sum += *c;
            }
            // Gain unitaire exact à toutes les phases (pas de modulation d'amplitude).
            for (k, c) in row.iter().enumerate() {
                coefs[p * taps + k] = (c / sum) as f32;
            }
        }
        Self { taps, coefs }
    }

    /// Retard de groupe introduit (en frames d'entrée).
    fn delay_frames(&self) -> usize {
        self.taps / 2 - 1
    }
}

// ============================================================================
// Côté sortie : rééchantillonneur + contrôle de dérive + volume + VU
// ============================================================================

struct OutputProcessor {
    cons: HeapCons<f32>,
    tel: Arc<Telemetry>,
    controls: Arc<Controls>,
    out_ch: usize,
    in_rate: f64,
    out_rate: f64,
    /// Ratio nominal in_rate / out_rate (frames d'entrée consommées par frame de sortie).
    base_step: f64,
    preset_target: f64,
    margin: f64,
    frac: f64,
    sinc: SincTable,
    /// Historique stéréo en miroir (2 × taps) : la fenêtre courante est toujours contiguë.
    hist: Vec<[f32; 2]>,
    hpos: usize,
    playing: bool,
    fill_avg: f64,
    /// Intégrale de l'erreur (s) : converge vers la dérive réelle, pas d'erreur statique.
    integ: f64,
    gain: f32,
    gain_coef: f32,
    fade: f32,
    fade_inc: f32,
}

impl OutputProcessor {
    fn new(
        cons: HeapCons<f32>,
        tel: Arc<Telemetry>,
        controls: Arc<Controls>,
        out_ch: usize,
        in_rate: f64,
        out_rate: f64,
        target_ms: f64,
    ) -> Self {
        let gain = if controls.muted.load(Ordering::Relaxed) { 0.0 } else { controls.volume() };
        let sinc = SincTable::new(in_rate, out_rate);
        Self {
            cons,
            tel,
            controls,
            out_ch: out_ch.max(1),
            in_rate,
            out_rate,
            base_step: in_rate / out_rate,
            preset_target: target_ms * in_rate / 1000.0,
            margin: 0.002 * in_rate,
            frac: 0.0,
            hist: vec![[0.0; 2]; 2 * sinc.taps],
            sinc,
            hpos: 0,
            playing: false,
            fill_avg: 0.0,
            integ: 0.0,
            gain,
            gain_coef: 1.0 - (-1.0 / (0.005 * out_rate)).exp() as f32, // ~5 ms
            fade: 0.0,
            fade_inc: (1.0 / (0.010 * out_rate)) as f32, // fondu 10 ms
        }
    }

    /// Lit une frame stéréo du ring buffer dans l'historique d'interpolation.
    #[inline(always)]
    fn pull_frame(&mut self) -> bool {
        if self.cons.occupied_len() < 2 {
            return false;
        }
        let mut fr = [0.0f32; 2];
        if self.cons.pop_slice(&mut fr) < 2 {
            return false;
        }
        let t = self.sinc.taps;
        self.hist[self.hpos] = fr;
        self.hist[self.hpos + t] = fr;
        self.hpos += 1;
        if self.hpos == t {
            self.hpos = 0;
        }
        true
    }

    /// Interpolation sinc à la position fractionnaire courante (2 phases voisines interpolées).
    #[inline(always)]
    fn interpolate(&self) -> (f32, f32) {
        let t = self.sinc.taps;
        let pf = self.frac * SINC_PHASES as f64;
        let p = (pf as usize).min(SINC_PHASES - 1);
        let a = (pf - p as f64) as f32;
        let c0 = &self.sinc.coefs[p * t..(p + 1) * t];
        let c1 = &self.sinc.coefs[(p + 1) * t..(p + 2) * t];
        let h = &self.hist[self.hpos..self.hpos + t];
        let (mut l0, mut r0, mut l1, mut r1) = (0.0f32, 0.0f32, 0.0f32, 0.0f32);
        for ((x, &k0), &k1) in h.iter().zip(c0).zip(c1) {
            l0 += x[0] * k0;
            r0 += x[1] * k0;
            l1 += x[0] * k1;
            r1 += x[1] * k1;
        }
        (l0 + a * (l1 - l0), r0 + a * (r1 - r0))
    }

    #[inline(always)]
    fn write_frame<T: SizedSample + FromSample<f32>>(data: &mut [T], base: usize, ch: usize, l: f32, r: f32) {
        if ch == 1 {
            data[base] = T::from_sample_((l + r) * 0.5);
        } else {
            data[base] = T::from_sample_(l);
            data[base + 1] = T::from_sample_(r);
            for s in &mut data[base + 2..base + ch] {
                *s = T::EQUILIBRIUM;
            }
        }
    }

    /// Callback de sortie : AUCUNE allocation, AUCUN verrou.
    #[inline]
    fn process<T: SizedSample + FromSample<f32>>(&mut self, data: &mut [T]) {
        let now = self.tel.now_ns();
        self.process_at(data, now);
    }

    fn process_at<T: SizedSample + FromSample<f32>>(&mut self, data: &mut [T], now_ns: u64) {
        let ch = self.out_ch;
        let frames = data.len() / ch;
        let tel = &*self.tel;
        tel.out_period.store(frames as u32, Ordering::Relaxed);

        // Cible dynamique : jamais en dessous de ce que les périodes réelles imposent
        // (pire cas : la sortie passe juste avant l'arrivée du bloc d'entrée suivant).
        let in_period = tel.in_period.load(Ordering::Relaxed) as f64;
        let out_in_frames = frames as f64 * self.base_step;
        let target = self.preset_target.max(out_in_frames + in_period + self.margin);
        tel.target_frames.store(target as u32, Ordering::Relaxed);

        // Remplissage « virtuel » continu = occupation + audio déjà capté mais pas encore livré.
        // Sans ça, avec des périodes E/S égales, la dérive s'accumule en phase sans être
        // visible, puis provoque un saut d'un bloc entier (coupure ou latence +10 ms).
        let occ = (self.cons.occupied_len() / 2) as f64;
        let last_in = tel.last_in_ns.load(Ordering::Relaxed);
        let since_in = (now_ns.saturating_sub(last_in) as f64 * 1e-9 * self.in_rate).min(in_period);
        let fill = occ + since_in;

        // Pré-remplissage (démarrage ou après une coupure).
        if !self.playing {
            if fill >= target && occ >= 4.0 {
                self.playing = true;
                self.fade = 0.0;
                self.frac = 0.0;
                self.fill_avg = fill;
                self.hist.fill([0.0; 2]);
                self.hpos = 0;
            } else {
                data.fill(T::EQUILIBRIUM);
                tel.fill_frames.store(fill as u32, Ordering::Relaxed);
                return;
            }
        }

        // Latence qui grimpe trop (sortie bloquée un moment...) : purge vers la cible.
        let high = 2.0 * target + in_period + out_in_frames;
        if fill > high {
            let excess = ((fill - target) as usize).min(occ as usize);
            self.cons.skip(excess * 2);
            self.fill_avg = target;
            tel.resyncs.fetch_add(1, Ordering::Relaxed);
        } else {
            let k = 1.0 - (-(frames as f64) / (0.5 * self.out_rate)).exp(); // lissage ~0.5 s
            self.fill_avg += k * (fill - self.fill_avg);
        }
        tel.fill_frames.store(self.fill_avg as u32, Ordering::Relaxed);

        // Compensation de dérive : régulateur PI sur le remplissage, amortissement critique.
        // Correction bornée à ±0.3 % (inaudible ; une dérive réelle est typiquement < 0.03 %).
        const KP: f64 = 0.003;
        const MAX_I: f64 = 0.002;
        const MAX_CORR: f64 = 0.003;
        let dt = frames as f64 / self.out_rate;
        let err = (self.fill_avg - target) / target.max(1.0);
        let ki = (self.in_rate / target.max(1.0)) * KP * KP / 4.0;
        self.integ = (self.integ + err * dt).clamp(-MAX_I / ki, MAX_I / ki);
        let corr = (KP * err + ki * self.integ).clamp(-MAX_CORR, MAX_CORR);
        let step = self.base_step * (1.0 + corr);
        tel.drift_ppm.store((corr * 1e6) as i32, Ordering::Relaxed);

        let target_gain = if self.controls.muted.load(Ordering::Relaxed) {
            0.0
        } else {
            self.controls.volume().clamp(0.0, MAX_VOLUME_PCT / 100.0)
        };

        let mut peak_l = 0.0f32;
        let mut peak_r = 0.0f32;
        let mut clipped = false;
        let mut i = 0;
        while i < frames {
            let (mut l, mut r) = self.interpolate();

            self.gain += (target_gain - self.gain) * self.gain_coef;
            if self.fade < 1.0 {
                self.fade = (self.fade + self.fade_inc).min(1.0);
            }
            let g = self.gain * self.fade;
            l *= g;
            r *= g;
            if !l.is_finite() {
                l = 0.0;
            }
            if !r.is_finite() {
                r = 0.0;
            }
            if l.abs() > 1.0 || r.abs() > 1.0 {
                clipped = true;
            }
            if self.gain > 1.0 {
                l = soft_clip(l);
                r = soft_clip(r);
            } else {
                l = l.clamp(-1.0, 1.0);
                r = r.clamp(-1.0, 1.0);
            }
            peak_l = peak_l.max(l.abs());
            peak_r = peak_r.max(r.abs());
            Self::write_frame(data, i * ch, ch, l, r);
            i += 1;

            self.frac += step;
            let mut starved = false;
            while self.frac >= 1.0 {
                self.frac -= 1.0;
                if !self.pull_frame() {
                    starved = true;
                    break;
                }
            }
            if starved {
                // Coupure : silence propre, puis re-pré-remplissage + fondu d'entrée.
                self.playing = false;
                self.tel.underruns.fetch_add(1, Ordering::Relaxed);
                data[i * ch..].fill(T::EQUILIBRIUM);
                break;
            }
        }

        let tel = &*self.tel;
        atomic_max_f32(&tel.peak_l, peak_l);
        atomic_max_f32(&tel.peak_r, peak_r);
        if clipped {
            tel.clipped.store(true, Ordering::Relaxed);
        }
    }
}

// ============================================================================
// Côté entrée : conversion -> f32 stéréo -> ring buffer
// ============================================================================

struct InputProcessor {
    prod: HeapProd<f32>,
    tel: Arc<Telemetry>,
    in_ch: usize,
}

impl InputProcessor {
    /// Callback d'entrée : AUCUNE allocation (tampon sur la pile), AUCUN verrou.
    fn process<T: SizedSample>(&mut self, data: &[T])
    where
        f32: FromSample<T>,
    {
        let ch = self.in_ch;
        let frames = data.len() / ch;
        self.tel.in_period.store(frames as u32, Ordering::Relaxed);
        self.tel.in_frames_total.fetch_add(frames as u64, Ordering::Relaxed);

        let mut tmp = [0.0f32; INPUT_CHUNK_FRAMES * 2];
        let mut dropped = false;
        for chunk in data.chunks(ch * INPUT_CHUNK_FRAMES) {
            let n = chunk.len() / ch;
            for f in 0..n {
                let b = f * ch;
                let l = f32::from_sample_(chunk[b]);
                let r = if ch > 1 { f32::from_sample_(chunk[b + 1]) } else { l };
                tmp[2 * f] = l;
                tmp[2 * f + 1] = r;
            }
            let want = n * 2;
            // Toujours un nombre pair d'échantillons pour garder L/R alignés.
            let room = self.prod.vacant_len() & !1;
            let k = want.min(room);
            if k > 0 {
                self.prod.push_slice(&tmp[..k]);
            }
            if k < want {
                dropped = true;
            }
        }
        self.tel.last_in_ns.store(self.tel.now_ns(), Ordering::Relaxed);
        if dropped {
            self.tel.overruns.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Paquet marqué « silence » par le pilote : on pousse des zéros (sans allocation).
    #[cfg_attr(not(windows), allow(dead_code))]
    fn process_silence(&mut self, frames: usize) {
        static ZEROS: [f32; 2048] = [0.0; 2048];
        let ch = self.in_ch.clamp(1, ZEROS.len());
        let per = ZEROS.len() / ch;
        let mut left = frames;
        while left > 0 {
            let n = left.min(per);
            self.process::<f32>(&ZEROS[..n * ch]);
            left -= n;
        }
        self.tel.in_period.store(frames as u32, Ordering::Relaxed);
    }
}

// ============================================================================
// Moteur (construit/détruit depuis le thread UI)
// ============================================================================

struct EngineInfo {
    in_name: String,
    out_name: String,
    in_rate: u32,
    out_rate: u32,
    in_ch: u16,
    out_ch: u16,
    in_fmt: SampleFormat,
    out_fmt: SampleFormat,
    backend: String,
    resampler_delay_ms: f64,
}

// Une seule instance, jamais déplacée dans le chemin temps réel : la taille n'importe pas.
#[allow(clippy::large_enum_variant)]
enum Backend {
    // Ordre de drop : la sortie s'arrête avant l'entrée.
    Cpal { _output: cpal::Stream, _input: cpal::Stream },
    #[cfg(windows)]
    Wasapi { _session: wasapi_ll::Session },
}

struct Engine {
    _backend: Backend,
    tel: Arc<Telemetry>,
    info: EngineInfo,
}

/// Crée télémétrie + ring buffer + processeurs pour un couple de formats.
fn make_processors(
    in_rate: u32,
    out_rate: u32,
    in_ch: u16,
    out_ch: u16,
    preset: LatencyPreset,
    controls: &Arc<Controls>,
) -> (Arc<Telemetry>, InputProcessor, OutputProcessor, f64) {
    let tel = Arc::new(Telemetry::default());
    let cap = ((in_rate as f64 * RING_SECONDS) as usize).max(4096) * 2;
    let (prod, cons) = HeapRb::<f32>::new(cap).split();
    let inp = InputProcessor { prod, tel: tel.clone(), in_ch: in_ch.max(1) as usize };
    let out = OutputProcessor::new(
        cons,
        tel.clone(),
        controls.clone(),
        out_ch.max(1) as usize,
        in_rate as f64,
        out_rate as f64,
        preset.target_ms(),
    );
    let delay_ms = out.sinc.delay_frames() as f64 / in_rate as f64 * 1000.0;
    (tel, inp, out, delay_ms)
}

fn device_name(d: &cpal::Device) -> Option<String> {
    d.description().ok().map(|desc| desc.name().to_string())
}

fn list_devices(input: bool) -> Vec<String> {
    let host = cpal::default_host();
    let mut names: Vec<String> = Vec::new();
    let iter: Option<Vec<cpal::Device>> = if input {
        host.input_devices().ok().map(|it| it.collect())
    } else {
        host.output_devices().ok().map(|it| it.collect())
    };
    for d in iter.unwrap_or_default() {
        if let Some(n) = device_name(&d) {
            if !names.contains(&n) {
                names.push(n);
            }
        }
    }
    names
}

fn find_device(host: &cpal::Host, name: Option<&str>, input: bool) -> Result<cpal::Device, String> {
    let kind = if input { "d'entrée" } else { "de sortie" };
    match name {
        None => {
            let d = if input { host.default_input_device() } else { host.default_output_device() };
            d.ok_or_else(|| format!("Aucun périphérique {kind} par défaut."))
        }
        Some(wanted) => {
            let devices: Vec<cpal::Device> = if input {
                host.input_devices().map_err(|e| format!("Énumération {kind} impossible : {e}"))?.collect()
            } else {
                host.output_devices().map_err(|e| format!("Énumération {kind} impossible : {e}"))?.collect()
            };
            devices
                .into_iter()
                .find(|d| device_name(d).as_deref() == Some(wanted))
                .ok_or_else(|| format!("Périphérique {kind} introuvable (débranché ?) : « {wanted} »"))
        }
    }
}

fn make_error_callback(tel: Arc<Telemetry>, ctx: egui::Context, input: bool) -> impl FnMut(cpal::Error) + Send + 'static {
    move |e: cpal::Error| {
        let kind = e.kind();
        if kind == ErrorKind::Xrun {
            tel.underruns.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let base = match kind {
            ErrorKind::DeviceNotAvailable => ERR_IN_LOST,
            ErrorKind::DeviceChanged | ErrorKind::StreamInvalidated => ERR_IN_INVALIDATED,
            _ => ERR_IN_OTHER,
        };
        let code = if input { base } else { base + 10 };
        let _ = tel.error.compare_exchange(ERR_NONE, code, Ordering::Relaxed, Ordering::Relaxed);
        ctx.request_repaint(); // réveille l'UI même minimisée
    }
}

fn build_input_stream(
    dev: &cpal::Device,
    cfg: StreamConfig,
    fmt: SampleFormat,
    proc_: InputProcessor,
    err: impl FnMut(cpal::Error) + Send + 'static,
) -> Result<cpal::Stream, cpal::Error> {
    fn go<T: SizedSample>(
        dev: &cpal::Device,
        cfg: StreamConfig,
        mut p: InputProcessor,
        err: impl FnMut(cpal::Error) + Send + 'static,
    ) -> Result<cpal::Stream, cpal::Error>
    where
        f32: FromSample<T>,
    {
        dev.build_input_stream::<T, _, _>(cfg, move |data: &[T], _: &cpal::InputCallbackInfo| p.process(data), err, None)
    }
    match fmt {
        SampleFormat::F32 => go::<f32>(dev, cfg, proc_, err),
        SampleFormat::F64 => go::<f64>(dev, cfg, proc_, err),
        SampleFormat::I16 => go::<i16>(dev, cfg, proc_, err),
        SampleFormat::U16 => go::<u16>(dev, cfg, proc_, err),
        SampleFormat::I32 => go::<i32>(dev, cfg, proc_, err),
        SampleFormat::U32 => go::<u32>(dev, cfg, proc_, err),
        SampleFormat::I8 => go::<i8>(dev, cfg, proc_, err),
        SampleFormat::U8 => go::<u8>(dev, cfg, proc_, err),
        other => Err(cpal::Error::with_message(
            ErrorKind::UnsupportedConfig,
            format!("Format d'échantillon d'entrée non supporté : {other}"),
        )),
    }
}

fn build_output_stream(
    dev: &cpal::Device,
    cfg: StreamConfig,
    fmt: SampleFormat,
    proc_: OutputProcessor,
    err: impl FnMut(cpal::Error) + Send + 'static,
) -> Result<cpal::Stream, cpal::Error> {
    fn go<T: SizedSample + FromSample<f32>>(
        dev: &cpal::Device,
        cfg: StreamConfig,
        mut p: OutputProcessor,
        err: impl FnMut(cpal::Error) + Send + 'static,
    ) -> Result<cpal::Stream, cpal::Error> {
        dev.build_output_stream::<T, _, _>(cfg, move |data: &mut [T], _: &cpal::OutputCallbackInfo| p.process(data), err, None)
    }
    match fmt {
        SampleFormat::F32 => go::<f32>(dev, cfg, proc_, err),
        SampleFormat::F64 => go::<f64>(dev, cfg, proc_, err),
        SampleFormat::I16 => go::<i16>(dev, cfg, proc_, err),
        SampleFormat::U16 => go::<u16>(dev, cfg, proc_, err),
        SampleFormat::I32 => go::<i32>(dev, cfg, proc_, err),
        SampleFormat::U32 => go::<u32>(dev, cfg, proc_, err),
        SampleFormat::I8 => go::<i8>(dev, cfg, proc_, err),
        SampleFormat::U8 => go::<u8>(dev, cfg, proc_, err),
        other => Err(cpal::Error::with_message(
            ErrorKind::UnsupportedConfig,
            format!("Format d'échantillon de sortie non supporté : {other}"),
        )),
    }
}

fn clamp_buffer(frames: u32, range: &SupportedBufferSize) -> BufferSize {
    match *range {
        SupportedBufferSize::Range { min, max } if min <= max => BufferSize::Fixed(frames.clamp(min, max)),
        _ => BufferSize::Fixed(frames),
    }
}

impl Engine {
    fn start(
        input: Option<&str>,
        output: Option<&str>,
        preset: LatencyPreset,
        controls: &Arc<Controls>,
        ctx: &egui::Context,
    ) -> Result<Engine, String> {
        let host = cpal::default_host();
        let in_dev = find_device(&host, input, true)?;
        let out_dev = find_device(&host, output, false)?;

        // 1) Moteur natif WASAPI basse latence ; 2) repli automatique sur cpal.
        #[cfg(windows)]
        let fallback_reason = match Self::start_wasapi(&in_dev, &out_dev, preset, controls, ctx) {
            Ok(engine) => return Ok(engine),
            Err(e) => Some(e),
        };
        #[cfg(not(windows))]
        let fallback_reason: Option<String> = None;

        let mut engine = Self::start_cpal(&in_dev, &out_dev, preset, controls, ctx)?;
        if let Some(reason) = fallback_reason {
            engine.info.backend = format!("WASAPI via cpal (mode compatibilité : {reason})");
        }
        Ok(engine)
    }

    #[cfg(windows)]
    fn start_wasapi(
        in_dev: &cpal::Device,
        out_dev: &cpal::Device,
        preset: LatencyPreset,
        controls: &Arc<Controls>,
        ctx: &egui::Context,
    ) -> Result<Engine, String> {
        use wasapi_ll::{ErrSink, Job};
        let endpoint = |d: &cpal::Device| d.id().map(|i| i.id().to_string()).map_err(|e| e.to_string());
        let in_id = endpoint(in_dev)?;
        let out_id = endpoint(out_dev)?;
        let stop = Arc::new(AtomicBool::new(false));
        let want = preset.hw_buffer_frames();
        let cap = wasapi_ll::open(in_id, true, want, stop.clone()).map_err(|e| format!("entrée : {e}"))?;
        let ren = wasapi_ll::open(out_id, false, want, stop.clone()).map_err(|e| format!("sortie : {e}"))?;
        let (cf, rf) = (cap.fmt, ren.fmt);
        let (tel, in_proc, out_proc, delay_ms) = make_processors(cf.rate, rf.rate, cf.channels, rf.channels, preset, controls);
        let mut threads = Vec::with_capacity(2);
        threads.extend(cap.start(Job::Capture(in_proc), ErrSink { tel: tel.clone(), ctx: ctx.clone(), input: true }));
        threads.extend(ren.start(Job::Render(out_proc), ErrSink { tel: tel.clone(), ctx: ctx.clone(), input: false }));
        let backend = if cf.low_latency || rf.low_latency {
            format!("WASAPI basse latence (IAudioClient3), périodes {} / {} frames", cf.period, rf.period)
        } else {
            format!("WASAPI natif, périodes {} / {} frames (minimum du pilote)", cf.period, rf.period)
        };
        Ok(Engine {
            _backend: Backend::Wasapi { _session: wasapi_ll::Session::new(stop, threads) },
            tel,
            info: EngineInfo {
                in_name: device_name(in_dev).unwrap_or_else(|| "?".into()),
                out_name: device_name(out_dev).unwrap_or_else(|| "?".into()),
                in_rate: cf.rate,
                out_rate: rf.rate,
                in_ch: cf.channels,
                out_ch: rf.channels,
                in_fmt: SampleFormat::F32,
                out_fmt: SampleFormat::F32,
                backend,
                resampler_delay_ms: delay_ms,
            },
        })
    }

    fn start_cpal(
        in_dev: &cpal::Device,
        out_dev: &cpal::Device,
        preset: LatencyPreset,
        controls: &Arc<Controls>,
        ctx: &egui::Context,
    ) -> Result<Engine, String> {
        let in_sup = in_dev
            .default_input_config()
            .map_err(|e| format!("Configuration d'entrée indisponible : {e}"))?;
        let out_sup = out_dev
            .default_output_config()
            .map_err(|e| format!("Configuration de sortie indisponible : {e}"))?;

        let in_rate = in_sup.sample_rate();
        let out_rate = out_sup.sample_rate();
        let in_ch = in_sup.channels().max(1);
        let out_ch = out_sup.channels().max(1);
        let in_fmt = in_sup.sample_format();
        let out_fmt = out_sup.sample_format();
        if in_rate == 0 || out_rate == 0 {
            return Err("Taux d'échantillonnage invalide rapporté par le pilote.".into());
        }

        // Essai 1 : buffer fixe du preset ; essai 2 : buffer par défaut du pilote.
        let mut attempts: Vec<(BufferSize, BufferSize, Option<u32>)> = Vec::new();
        if let Some(frames48) = preset.hw_buffer_frames() {
            let fi = ((frames48 as u64 * in_rate as u64) / 48_000).max(32) as u32;
            let fo = ((frames48 as u64 * out_rate as u64) / 48_000).max(32) as u32;
            attempts.push((clamp_buffer(fi, in_sup.buffer_size()), clamp_buffer(fo, out_sup.buffer_size()), Some(frames48)));
        }
        attempts.push((BufferSize::Default, BufferSize::Default, None));

        let mut last_err = String::from("échec inconnu");
        for (in_bs, out_bs, fixed) in attempts {
            let (tel, in_proc, out_proc, delay_ms) = make_processors(in_rate, out_rate, in_ch, out_ch, preset, controls);
            let in_cfg = StreamConfig { channels: in_ch, sample_rate: in_rate, buffer_size: in_bs };
            let out_cfg = StreamConfig { channels: out_ch, sample_rate: out_rate, buffer_size: out_bs };

            let input_stream = match build_input_stream(
                in_dev,
                in_cfg,
                in_fmt,
                in_proc,
                make_error_callback(tel.clone(), ctx.clone(), true),
            ) {
                Ok(s) => s,
                Err(e) => {
                    last_err = format!("Ouverture de l'entrée impossible : {e}");
                    continue;
                }
            };
            let output_stream = match build_output_stream(
                out_dev,
                out_cfg,
                out_fmt,
                out_proc,
                make_error_callback(tel.clone(), ctx.clone(), false),
            ) {
                Ok(s) => s,
                Err(e) => {
                    last_err = format!("Ouverture de la sortie impossible : {e}");
                    continue;
                }
            };
            if let Err(e) = input_stream.play() {
                last_err = format!("Démarrage de l'entrée impossible : {e}");
                continue;
            }
            if let Err(e) = output_stream.play() {
                last_err = format!("Démarrage de la sortie impossible : {e}");
                continue;
            }
            return Ok(Engine {
                _backend: Backend::Cpal { _output: output_stream, _input: input_stream },
                tel,
                info: EngineInfo {
                    in_name: device_name(in_dev).unwrap_or_else(|| "?".into()),
                    out_name: device_name(out_dev).unwrap_or_else(|| "?".into()),
                    in_rate,
                    out_rate,
                    in_ch,
                    out_ch,
                    in_fmt,
                    out_fmt,
                    backend: match fixed {
                        Some(n) => format!("WASAPI partagé via cpal, buffer demandé {n} frames"),
                        None => "WASAPI partagé via cpal, buffer du pilote".to_string(),
                    },
                    resampler_delay_ms: delay_ms,
                },
            });
        }
        Err(last_err)
    }

    /// Latence bout-en-bout estimée (ms) : tampon virtuel (inclut l'audio en cours de
    /// capture) + demi-période d'entrée + période de sortie + retard du filtre sinc.
    /// Hors latence interne du pilote.
    fn latency_ms(&self) -> f64 {
        let t = &self.tel;
        let ir = self.info.in_rate as f64;
        let or = self.info.out_rate as f64;
        let inp = 0.5 * t.in_period.load(Ordering::Relaxed) as f64 / ir;
        let ring = t.fill_frames.load(Ordering::Relaxed) as f64 / ir;
        let out = t.out_period.load(Ordering::Relaxed) as f64 / or;
        (inp + ring + out) * 1000.0 + self.info.resampler_delay_ms
    }
}

// ============================================================================
// Moteur WASAPI natif basse latence (Windows) : IAudioClient3 + MMCSS "Pro Audio"
// ============================================================================
//
// IAudioClient3::InitializeSharedAudioStream permet, en mode PARTAGÉ (les autres applis
// continuent de jouer), des périodes bien plus courtes que les 10 ms standard : souvent
// 128-144 frames (~3 ms) avec les pilotes HD Audio / USB Audio 2.0 de Windows 10/11.
// Chaque sens tourne dans son propre thread piloté par événement, en priorité MMCSS.
// En cas d'échec (pilote, format non flottant…), Engine::start se replie sur cpal.

#[cfg(windows)]
mod wasapi_ll {
    use super::*;
    use std::sync::mpsc::{self, Sender};
    use std::thread::JoinHandle;
    use windows::core::{w, Interface, PCWSTR};
    use windows::Win32::Foundation::{CloseHandle, HANDLE, WAIT_OBJECT_0, WAIT_TIMEOUT};
    use windows::Win32::Media::Audio::{
        IAudioCaptureClient, IAudioClient, IAudioClient3, IAudioRenderClient, IMMDeviceEnumerator, MMDeviceEnumerator,
        AUDCLNT_BUFFERFLAGS_DATA_DISCONTINUITY, AUDCLNT_BUFFERFLAGS_SILENT, AUDCLNT_E_DEVICE_INVALIDATED,
        AUDCLNT_SHAREMODE_SHARED, AUDCLNT_STREAMFLAGS_EVENTCALLBACK, WAVEFORMATEX, WAVEFORMATEXTENSIBLE,
    };
    use windows::Win32::Media::KernelStreaming::WAVE_FORMAT_EXTENSIBLE;
    use windows::Win32::Media::Multimedia::{KSDATAFORMAT_SUBTYPE_IEEE_FLOAT, WAVE_FORMAT_IEEE_FLOAT};
    use windows::Win32::System::Com::{
        CoCreateInstance, CoInitializeEx, CoTaskMemFree, CoUninitialize, CLSCTX_ALL, COINIT_MULTITHREADED,
    };
    use windows::Win32::System::Threading::{
        AvRevertMmThreadCharacteristics, AvSetMmThreadCharacteristicsW, CreateEventW, GetCurrentThread,
        SetThreadPriority, WaitForSingleObject, THREAD_PRIORITY_TIME_CRITICAL,
    };

    /// Délai sans événement du pilote au-delà duquel le flux est considéré comme mort.
    const STALL_MS: u32 = 2000;
    const WAIT_MS: u32 = 100;

    #[derive(Clone, Copy)]
    pub struct DevFormat {
        pub rate: u32,
        pub channels: u16,
        pub period: u32,
        pub low_latency: bool,
    }

    pub enum Job {
        Capture(InputProcessor),
        Render(OutputProcessor),
    }

    /// Remonte une erreur fatale à l'UI (atomique + réveil), première erreur gagnante.
    pub struct ErrSink {
        pub tel: Arc<Telemetry>,
        pub ctx: egui::Context,
        pub input: bool,
    }

    impl ErrSink {
        fn report(&self, base: u8) {
            let code = if self.input { base } else { base + 10 };
            let _ = self.tel.error.compare_exchange(ERR_NONE, code, Ordering::Relaxed, Ordering::Relaxed);
            self.ctx.request_repaint();
        }
        fn report_hr(&self, e: &windows::core::Error) {
            self.report(if e.code() == AUDCLNT_E_DEVICE_INVALIDATED { ERR_IN_LOST } else { ERR_IN_OTHER });
        }
    }

    /// Flux ouvert (client initialisé) dont le thread attend son processeur.
    pub struct Opened {
        pub fmt: DevFormat,
        tx: Option<Sender<(Job, ErrSink)>>,
        join: Option<JoinHandle<()>>,
    }

    impl Opened {
        pub fn start(mut self, job: Job, sink: ErrSink) -> Option<JoinHandle<()>> {
            if let Some(tx) = self.tx.take() {
                let _ = tx.send((job, sink));
            }
            self.join.take()
        }
    }

    impl Drop for Opened {
        fn drop(&mut self) {
            self.tx = None; // le thread voit le canal fermé et se termine
            if let Some(j) = self.join.take() {
                let _ = j.join();
            }
        }
    }

    /// Session active : l'arrêt est demandé puis les threads sont attendus (≤ 100 ms).
    pub struct Session {
        stop: Arc<AtomicBool>,
        threads: Vec<JoinHandle<()>>,
    }

    impl Session {
        pub fn new(stop: Arc<AtomicBool>, threads: Vec<JoinHandle<()>>) -> Self {
            Self { stop, threads }
        }
    }

    impl Drop for Session {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            for t in self.threads.drain(..) {
                let _ = t.join();
            }
        }
    }

    pub fn open(endpoint_id: String, capture: bool, want48: Option<u32>, stop: Arc<AtomicBool>) -> Result<Opened, String> {
        let (fmt_tx, fmt_rx) = mpsc::channel::<Result<DevFormat, String>>();
        let (job_tx, job_rx) = mpsc::channel::<(Job, ErrSink)>();
        let join = std::thread::Builder::new()
            .name(if capture { "wasapi-capture" } else { "wasapi-rendu" }.into())
            .spawn(move || {
                let _com = ComGuard::init();
                // SAFETY : appels COM/WASAPI sur ce thread, COM initialisé juste au-dessus.
                let dev = match unsafe { Device::open(&endpoint_id, want48) } {
                    Ok(d) => d,
                    Err(e) => {
                        let _ = fmt_tx.send(Err(e));
                        return;
                    }
                };
                if fmt_tx.send(Ok(dev.fmt)).is_err() {
                    return;
                }
                let Ok((job, sink)) = job_rx.recv() else { return };
                let _mmcss = Mmcss::enter();
                // SAFETY : idem, objets COM créés et utilisés sur ce thread uniquement.
                unsafe {
                    match job {
                        Job::Capture(p) => dev.run_capture(p, &sink, &stop),
                        Job::Render(p) => dev.run_render(p, &sink, &stop),
                    }
                }
            })
            .map_err(|e| format!("thread audio : {e}"))?;
        match fmt_rx.recv_timeout(Duration::from_secs(5)) {
            Ok(Ok(fmt)) => Ok(Opened { fmt, tx: Some(job_tx), join: Some(join) }),
            Ok(Err(e)) => {
                drop(job_tx);
                let _ = join.join();
                Err(e)
            }
            Err(_) => Err("délai d'initialisation dépassé".into()),
        }
    }

    struct ComGuard(bool);

    impl ComGuard {
        fn init() -> Self {
            // SAFETY : initialisation COM du thread courant, annulée dans Drop si réussie.
            Self(unsafe { CoInitializeEx(None, COINIT_MULTITHREADED) }.is_ok())
        }
    }

    impl Drop for ComGuard {
        fn drop(&mut self) {
            if self.0 {
                // SAFETY : appariée à un CoInitializeEx réussi sur ce même thread.
                unsafe { CoUninitialize() };
            }
        }
    }

    /// Priorité temps réel via le service MMCSS ("Pro Audio"), sinon TIME_CRITICAL.
    struct Mmcss(Option<HANDLE>);

    impl Mmcss {
        fn enter() -> Self {
            let mut task = 0u32;
            // SAFETY : API Windows sans pointeur conservé ; le handle est rendu dans Drop.
            match unsafe { AvSetMmThreadCharacteristicsW(w!("Pro Audio"), &mut task) } {
                Ok(h) => Self(Some(h)),
                Err(_) => {
                    // SAFETY : pseudo-handle du thread courant.
                    unsafe {
                        let _ = SetThreadPriority(GetCurrentThread(), THREAD_PRIORITY_TIME_CRITICAL);
                    }
                    Self(None)
                }
            }
        }
    }

    impl Drop for Mmcss {
        fn drop(&mut self) {
            if let Some(h) = self.0 {
                // SAFETY : handle obtenu par AvSetMmThreadCharacteristicsW sur ce thread.
                unsafe {
                    let _ = AvRevertMmThreadCharacteristics(h);
                }
            }
        }
    }

    /// Libère un format alloué par WASAPI.
    struct CoMem(*mut WAVEFORMATEX);

    impl Drop for CoMem {
        fn drop(&mut self) {
            // SAFETY : pointeur renvoyé par GetMixFormat, libéré une seule fois.
            unsafe { CoTaskMemFree(Some(self.0 as *const _)) };
        }
    }

    struct Device {
        client: IAudioClient,
        event: HANDLE,
        buffer: u32,
        fmt: DevFormat,
    }

    impl Drop for Device {
        fn drop(&mut self) {
            // SAFETY : client et événement appartiennent à ce Device.
            unsafe {
                let _ = self.client.Stop();
                if !self.event.is_invalid() {
                    let _ = CloseHandle(self.event);
                }
            }
        }
    }

    fn ctx_err(what: &'static str) -> impl Fn(windows::core::Error) -> String {
        move |e| format!("{what} ({e})")
    }

    impl Device {
        unsafe fn open(id: &str, want48: Option<u32>) -> Result<Device, String> {
            unsafe {
                let enumerator: IMMDeviceEnumerator =
                    CoCreateInstance(&MMDeviceEnumerator, None, CLSCTX_ALL).map_err(ctx_err("énumérateur audio"))?;
                let wide: Vec<u16> = id.encode_utf16().chain(std::iter::once(0)).collect();
                let device = enumerator.GetDevice(PCWSTR(wide.as_ptr())).map_err(ctx_err("périphérique introuvable"))?;
                let client3: IAudioClient3 =
                    device.Activate(CLSCTX_ALL, None).map_err(ctx_err("IAudioClient3 indisponible"))?;
                let pfmt = client3.GetMixFormat().map_err(ctx_err("format de mixage"))?;
                let _free = CoMem(pfmt);

                // WAVEFORMATEX est « packed » : copie par valeur, jamais de référence.
                let f = std::ptr::read_unaligned(pfmt);
                let tag = f.wFormatTag as u32;
                let bits = f.wBitsPerSample;
                let cb = f.cbSize;
                let is_float = bits == 32
                    && (tag == WAVE_FORMAT_IEEE_FLOAT
                        || (tag == WAVE_FORMAT_EXTENSIBLE && cb >= 22 && {
                            let ext = std::ptr::read_unaligned(pfmt as *const WAVEFORMATEXTENSIBLE);
                            let sub = ext.SubFormat;
                            sub == KSDATAFORMAT_SUBTYPE_IEEE_FLOAT
                        }));
                if !is_float {
                    return Err("format de mixage non flottant".into());
                }
                let rate = f.nSamplesPerSec;
                let channels = f.nChannels.max(1);
                let flags = AUDCLNT_STREAMFLAGS_EVENTCALLBACK;

                // 1) IAudioClient3 : période la plus courte compatible avec le preset.
                let (mut def, mut fund, mut min, mut max) = (0u32, 0u32, 0u32, 0u32);
                let mut chosen: Option<(IAudioClient, u32, bool)> = None;
                if client3.GetSharedModeEnginePeriod(pfmt, &mut def, &mut fund, &mut min, &mut max).is_ok()
                    && fund > 0
                    && min > 0
                    && max >= min
                {
                    let want = want48.map(|w| ((w as u64 * rate as u64) / 48_000) as u32).unwrap_or(def);
                    let p = (want.clamp(min, max).div_ceil(fund) * fund).min(max);
                    if client3.InitializeSharedAudioStream(flags, p, pfmt, None).is_ok() {
                        if let Ok(c) = client3.cast::<IAudioClient>() {
                            chosen = Some((c, p, p < def));
                        }
                    }
                }
                // 2) Repli : IAudioClient classique (période par défaut du moteur, ~10 ms).
                let (client, period, low_latency) = match chosen {
                    Some(c) => c,
                    None => {
                        let c: IAudioClient = device.Activate(CLSCTX_ALL, None).map_err(ctx_err("IAudioClient"))?;
                        c.Initialize(AUDCLNT_SHAREMODE_SHARED, flags, 0, 0, pfmt, None)
                            .map_err(ctx_err("initialisation WASAPI"))?;
                        let mut hns = 0i64;
                        let _ = c.GetDevicePeriod(Some(&mut hns), None);
                        let p = ((hns.max(0) as u64 * rate as u64) / 10_000_000) as u32;
                        (c, p, false)
                    }
                };
                let mut dev = Device {
                    client,
                    event: HANDLE::default(),
                    buffer: 0,
                    fmt: DevFormat { rate, channels, period, low_latency },
                };
                dev.event = CreateEventW(None, false, false, PCWSTR::null()).map_err(ctx_err("événement"))?;
                dev.client.SetEventHandle(dev.event).map_err(ctx_err("SetEventHandle"))?;
                dev.buffer = dev.client.GetBufferSize().map_err(ctx_err("taille du buffer"))?;
                Ok(dev)
            }
        }

        /// Attend l'événement du pilote. `Ok(true)` = données prêtes, `Ok(false)` = rien (arrêt).
        unsafe fn wait(&self, idle_ms: &mut u32, sink: &ErrSink) -> Option<bool> {
            let r = unsafe { WaitForSingleObject(self.event, WAIT_MS) };
            if r == WAIT_OBJECT_0 {
                *idle_ms = 0;
                Some(true)
            } else if r == WAIT_TIMEOUT {
                *idle_ms += WAIT_MS;
                if *idle_ms >= STALL_MS {
                    sink.report(ERR_IN_OTHER);
                    None
                } else {
                    Some(false)
                }
            } else {
                sink.report(ERR_IN_OTHER);
                None
            }
        }

        unsafe fn run_render(&self, mut p: OutputProcessor, sink: &ErrSink, stop: &AtomicBool) {
            unsafe {
                let render: IAudioRenderClient = match self.client.GetService() {
                    Ok(r) => r,
                    Err(e) => return sink.report_hr(&e),
                };
                let ch = self.fmt.channels as usize;
                // Pré-remplissage silencieux : pas de craquement au démarrage.
                if render.GetBuffer(self.buffer).is_ok() {
                    let _ = render.ReleaseBuffer(self.buffer, AUDCLNT_BUFFERFLAGS_SILENT.0 as u32);
                }
                if let Err(e) = self.client.Start() {
                    return sink.report_hr(&e);
                }
                let mut idle = 0u32;
                while !stop.load(Ordering::Relaxed) {
                    match self.wait(&mut idle, sink) {
                        None => return,
                        Some(false) => continue,
                        Some(true) => {}
                    }
                    let pad = match self.client.GetCurrentPadding() {
                        Ok(v) => v,
                        Err(e) => return sink.report_hr(&e),
                    };
                    let avail = self.buffer.saturating_sub(pad);
                    if avail == 0 {
                        continue;
                    }
                    let ptr = match render.GetBuffer(avail) {
                        Ok(ptr) => ptr,
                        Err(e) => return sink.report_hr(&e),
                    };
                    // SAFETY : WASAPI fournit `avail` frames f32 entrelacées, alignées.
                    let data = std::slice::from_raw_parts_mut(ptr as *mut f32, avail as usize * ch);
                    p.process::<f32>(data);
                    if let Err(e) = render.ReleaseBuffer(avail, 0) {
                        return sink.report_hr(&e);
                    }
                }
            }
        }

        unsafe fn run_capture(&self, mut p: InputProcessor, sink: &ErrSink, stop: &AtomicBool) {
            unsafe {
                let capture: IAudioCaptureClient = match self.client.GetService() {
                    Ok(c) => c,
                    Err(e) => return sink.report_hr(&e),
                };
                let ch = self.fmt.channels as usize;
                if let Err(e) = self.client.Start() {
                    return sink.report_hr(&e);
                }
                let silent = AUDCLNT_BUFFERFLAGS_SILENT.0 as u32;
                let discont = AUDCLNT_BUFFERFLAGS_DATA_DISCONTINUITY.0 as u32;
                let mut first = true;
                let mut idle = 0u32;
                while !stop.load(Ordering::Relaxed) {
                    match self.wait(&mut idle, sink) {
                        None => return,
                        Some(false) => continue,
                        Some(true) => {}
                    }
                    loop {
                        match capture.GetNextPacketSize() {
                            Ok(0) => break,
                            Ok(_) => {}
                            Err(e) => return sink.report_hr(&e),
                        }
                        let mut ptr: *mut u8 = std::ptr::null_mut();
                        let mut frames = 0u32;
                        let mut flags = 0u32;
                        if let Err(e) = capture.GetBuffer(&mut ptr, &mut frames, &mut flags, None, None) {
                            return sink.report_hr(&e);
                        }
                        if frames > 0 {
                            if flags & silent != 0 || ptr.is_null() {
                                p.process_silence(frames as usize);
                            } else {
                                // SAFETY : `frames` frames f32 entrelacées valides jusqu'à ReleaseBuffer.
                                let data = std::slice::from_raw_parts(ptr as *const f32, frames as usize * ch);
                                p.process::<f32>(data);
                            }
                            if !first && flags & discont != 0 {
                                p.tel.overruns.fetch_add(1, Ordering::Relaxed);
                            }
                            first = false;
                        }
                        if let Err(e) = capture.ReleaseBuffer(frames) {
                            return sink.report_hr(&e);
                        }
                    }
                }
            }
        }
    }
}

fn error_message(code: u8) -> &'static str {
    match code {
        ERR_IN_LOST => "Le périphérique d'entrée a été débranché ou est indisponible.",
        ERR_IN_INVALIDATED => "Le périphérique d'entrée a changé de configuration.",
        ERR_IN_OTHER => "Erreur du flux d'entrée (pilote).",
        ERR_OUT_LOST => "Le périphérique de sortie a été débranché ou est indisponible.",
        ERR_OUT_INVALIDATED => "Le périphérique de sortie a changé de configuration.",
        ERR_OUT_OTHER => "Erreur du flux de sortie (pilote).",
        _ => "Erreur audio inconnue.",
    }
}

fn fmt_rate(r: u32) -> String {
    if r.is_multiple_of(1000) {
        format!("{} kHz", r / 1000)
    } else {
        format!("{:.1} kHz", r as f64 / 1000.0)
    }
}

// ============================================================================
// VU-mètre (état côté UI)
// ============================================================================

#[derive(Default)]
struct MeterChannel {
    level: f32,
    peak: f32,
    peak_time: Option<Instant>,
}

impl MeterChannel {
    fn update(&mut self, new_peak: f32, dt: f32, now: Instant) {
        let fall = 10f32.powf(-26.0 * dt / 20.0); // retombée 26 dB/s
        self.level = new_peak.max(self.level * fall);
        let hold_expired = self.peak_time.is_none_or(|t| now.duration_since(t) > Duration::from_millis(1500));
        if new_peak >= self.peak {
            self.peak = new_peak;
            self.peak_time = Some(now);
        } else if hold_expired {
            self.peak = (self.peak * 10f32.powf(-40.0 * dt / 20.0)).max(self.level);
        }
    }
}

#[derive(Default)]
struct Meters {
    l: MeterChannel,
    r: MeterChannel,
    clip_until: Option<Instant>,
    last: Option<Instant>,
}

const METER_MIN_DB: f32 = -60.0;

fn db_norm(lin: f32) -> f32 {
    if lin <= 0.0 {
        return 0.0;
    }
    let db = 20.0 * lin.log10();
    ((db - METER_MIN_DB) / -METER_MIN_DB).clamp(0.0, 1.0)
}

fn db_to_norm(db: f32) -> f32 {
    ((db - METER_MIN_DB) / -METER_MIN_DB).clamp(0.0, 1.0)
}

/// Cadre de section pleine largeur.
fn section(ui: &mut egui::Ui, add: impl FnOnce(&mut egui::Ui)) {
    egui::Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        add(ui);
    });
}

fn draw_meter_bar(ui: &mut egui::Ui, label: &str, ch: &MeterChannel) {
    use egui::{pos2, vec2, Color32, Rect, Sense, Stroke};
    ui.horizontal(|ui| {
        ui.label(egui::RichText::new(label).monospace().strong());
        let w = (ui.available_width() - 6.0).max(60.0);
        let (rect, _) = ui.allocate_exact_size(vec2(w, 16.0), Sense::hover());
        let p = ui.painter();
        p.rect_filled(rect, 3.0, Color32::from_gray(50));
        let lvl = db_norm(ch.level);
        let zones = [
            (0.0, db_to_norm(-12.0), Color32::from_rgb(46, 194, 86)),
            (db_to_norm(-12.0), db_to_norm(-3.0), Color32::from_rgb(235, 200, 40)),
            (db_to_norm(-3.0), 1.0, Color32::from_rgb(230, 55, 45)),
        ];
        for (a, b, col) in zones {
            let b = b.min(lvl);
            if b > a {
                let r = Rect::from_min_max(
                    pos2(rect.left() + a * rect.width(), rect.top() + 1.0),
                    pos2(rect.left() + b * rect.width(), rect.bottom() - 1.0),
                );
                p.rect_filled(r, 0.0, col);
            }
        }
        for db in [-48.0, -36.0, -24.0, -12.0, -6.0, -3.0] {
            let x = rect.left() + db_to_norm(db) * rect.width();
            p.line_segment([pos2(x, rect.bottom() - 4.0), pos2(x, rect.bottom())], Stroke::new(1.0, Color32::from_gray(110)));
        }
        let pk = db_norm(ch.peak);
        if pk > 0.0 {
            let x = rect.left() + pk * rect.width();
            p.line_segment([pos2(x, rect.top()), pos2(x, rect.bottom())], Stroke::new(2.0, Color32::WHITE));
        }
    });
}

// ============================================================================
// Application
// ============================================================================

enum Action {
    Start,
    Stop,
    Restart,
    Refresh,
    HotkeyChanged,
    ResetCounters,
}

struct AudioMonitorApp {
    settings: Settings,
    saved: Settings,
    config_path: Option<PathBuf>,
    dirty_since: Option<Instant>,
    controls: Arc<Controls>,
    engine: Option<Engine>,
    inputs: Vec<String>,
    outputs: Vec<String>,
    status: Option<(String, bool)>, // (message, est_une_erreur)
    hk_manager: Option<GlobalHotKeyManager>,
    hk_registered: Option<HotKey>,
    hk_status: Option<String>,
    meters: Meters,
    restart_attempts: u32,
    last_in_total: u64,
    last_in_change: Instant,
}

impl AudioMonitorApp {
    fn new(cc: &eframe::CreationContext<'_>, settings: Settings, config_path: Option<PathBuf>) -> Self {
        cc.egui_ctx.set_theme(settings.theme.preference());
        let controls = Arc::new(Controls::new(settings.volume_pct / 100.0, settings.muted));

        // Le handler est appelé directement depuis la boucle de messages Windows :
        // le mute fonctionne même fenêtre minimisée / sans focus (en jeu).
        {
            let controls = controls.clone();
            let ctx = cc.egui_ctx.clone();
            GlobalHotKeyEvent::set_event_handler(Some(move |ev: GlobalHotKeyEvent| {
                if ev.state() == HotKeyState::Pressed
                    && controls.hotkey_active.load(Ordering::Relaxed)
                    && ev.id() == controls.hotkey_id.load(Ordering::Relaxed)
                {
                    controls.muted.fetch_xor(true, Ordering::Relaxed);
                    ctx.request_repaint();
                }
            }));
        }

        let (hk_manager, hk_status) = match GlobalHotKeyManager::new() {
            Ok(m) => (Some(m), None),
            Err(e) => (None, Some(format!("Raccourcis globaux indisponibles : {e}"))),
        };

        let mut app = Self {
            saved: settings.clone(),
            settings,
            config_path,
            dirty_since: None,
            controls,
            engine: None,
            inputs: Vec::new(),
            outputs: Vec::new(),
            status: None,
            hk_manager,
            hk_registered: None,
            hk_status,
            meters: Meters::default(),
            restart_attempts: 0,
            last_in_total: 0,
            last_in_change: Instant::now(),
        };
        app.refresh_devices();
        app.apply_hotkey();
        if app.settings.auto_start {
            app.start(&cc.egui_ctx);
        }
        app
    }

    fn refresh_devices(&mut self) {
        self.inputs = list_devices(true);
        self.outputs = list_devices(false);
    }

    fn apply_hotkey(&mut self) {
        let Some(mgr) = self.hk_manager.as_ref() else { return };
        self.controls.hotkey_active.store(false, Ordering::Relaxed);
        if let Some(old) = self.hk_registered.take() {
            let _ = mgr.unregister(old);
        }
        if !self.settings.hotkey_enabled {
            self.hk_status = None;
            return;
        }
        let hk = self.settings.hotkey();
        match mgr.register(hk) {
            Ok(()) => {
                self.controls.hotkey_id.store(hk.id(), Ordering::Relaxed);
                self.controls.hotkey_active.store(true, Ordering::Relaxed);
                self.hk_registered = Some(hk);
                self.hk_status = None;
            }
            Err(e) => {
                self.hk_status = Some(format!("Impossible d'enregistrer {} : {e}", self.settings.hotkey_label()));
            }
        }
    }

    fn start(&mut self, ctx: &egui::Context) {
        self.stop();
        match Engine::start(
            self.settings.input_device.as_deref(),
            self.settings.output_device.as_deref(),
            self.settings.preset,
            &self.controls,
            ctx,
        ) {
            Ok(engine) => {
                self.engine = Some(engine);
                self.status = None;
                self.last_in_total = 0;
                self.last_in_change = Instant::now();
                self.meters = Meters::default();
            }
            Err(e) => self.status = Some((e, true)),
        }
        ctx.request_repaint();
    }

    fn stop(&mut self) {
        self.engine = None; // drop => arrêt propre des flux
        self.meters = Meters::default();
    }

    fn save_now(&mut self) {
        if let Some(p) = save_settings(&self.settings, self.config_path.as_ref()) {
            self.config_path = Some(p);
        }
        self.saved = self.settings.clone();
        self.dirty_since = None;
    }

    /// Erreurs de flux, VU-mètres, watchdog. Appelé même fenêtre cachée sur réveil.
    fn poll_engine(&mut self, ctx: &egui::Context) {
        let Some(engine) = self.engine.as_ref() else { return };
        let code = engine.tel.error.load(Ordering::Relaxed);
        if code != ERR_NONE {
            let invalidated = code == ERR_IN_INVALIDATED || code == ERR_OUT_INVALIDATED;
            self.stop();
            if invalidated && self.restart_attempts < 3 {
                // Changement de format côté Windows : on reconstruit automatiquement.
                self.restart_attempts += 1;
                self.start(ctx);
                if self.engine.is_some() {
                    self.status = Some(("Flux reconstruit après un changement de configuration.".into(), false));
                    return;
                }
            }
            self.status = Some((format!("Routage arrêté : {}", error_message(code)), true));
            return;
        }

        let now = Instant::now();
        let dt = self.meters.last.map_or(0.04, |t| now.duration_since(t).as_secs_f32()).min(0.5);
        self.meters.last = Some(now);
        let pl = f32::from_bits(engine.tel.peak_l.swap(0, Ordering::Relaxed));
        let pr = f32::from_bits(engine.tel.peak_r.swap(0, Ordering::Relaxed));
        self.meters.l.update(pl, dt, now);
        self.meters.r.update(pr, dt, now);
        if engine.tel.clipped.swap(false, Ordering::Relaxed) {
            self.meters.clip_until = Some(now + Duration::from_millis(1500));
        }

        let total = engine.tel.in_frames_total.load(Ordering::Relaxed);
        if total != self.last_in_total {
            self.last_in_total = total;
            self.last_in_change = now;
        }
    }

    fn draw(&mut self, ui: &mut egui::Ui) {
        let mut action: Option<Action> = None;
        let running = self.engine.is_some();

        ui.horizontal(|ui| {
            ui.heading(APP_NAME);
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                let (txt, col) = if running {
                    ("EN COURS", egui::Color32::from_rgb(60, 200, 90))
                } else {
                    ("ARRÊTÉ", egui::Color32::GRAY)
                };
                ui.label(egui::RichText::new(txt).color(col).strong());
            });
        });
        ui.separator();

        // --- Périphériques -------------------------------------------------
        section(ui, |ui| {
            ui.horizontal(|ui| {
                ui.strong("Périphériques");
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui.button("Rafraîchir").clicked() {
                        action = Some(Action::Refresh);
                    }
                });
            });
            let combo_w = ui.available_width() - 80.0;
            for input in [true, false] {
                let (label, list, sel) = if input {
                    ("Entrée :", &self.inputs, &mut self.settings.input_device)
                } else {
                    ("Sortie :", &self.outputs, &mut self.settings.output_device)
                };
                ui.horizontal(|ui| {
                    ui.add_sized([70.0, 18.0], egui::Label::new(label));
                    let shown = sel.clone().unwrap_or_else(|| "Par défaut (système)".into());
                    let before = sel.clone();
                    egui::ComboBox::from_id_salt(if input { "in_dev" } else { "out_dev" })
                        .width(combo_w.max(120.0))
                        .selected_text(shown)
                        .show_ui(ui, |ui| {
                            ui.selectable_value(sel, None, "Par défaut (système)");
                            for name in list {
                                ui.selectable_value(sel, Some(name.clone()), name.as_str());
                            }
                            if let Some(cur) = before.as_ref() {
                                if !list.contains(cur) {
                                    ui.label(egui::RichText::new(format!("{cur} (absent)")).weak());
                                }
                            }
                        });
                    if *sel != before && running {
                        action = Some(Action::Restart);
                    }
                });
            }
        });

        // --- Démarrer / Arrêter -------------------------------------------
        ui.add_space(4.0);
        let (txt, fill) = if running {
            ("Arrêter le routage", egui::Color32::from_rgb(150, 45, 45))
        } else {
            ("Démarrer le routage", egui::Color32::from_rgb(40, 120, 60))
        };
        let btn = egui::Button::new(egui::RichText::new(txt).size(16.0).color(egui::Color32::WHITE)).fill(fill);
        if ui.add_sized([ui.available_width(), 34.0], btn).clicked() {
            action = Some(if running { Action::Stop } else { Action::Start });
        }
        if let Some((msg, is_err)) = &self.status {
            let col = if *is_err { egui::Color32::from_rgb(255, 110, 100) } else { egui::Color32::from_rgb(120, 200, 255) };
            ui.label(egui::RichText::new(msg).color(col));
        }

        // --- Volume ---------------------------------------------------------
        ui.add_space(4.0);
        section(ui, |ui| {
            ui.horizontal(|ui| {
                ui.strong("Volume");
                let muted = self.settings.muted;
                let mute_txt = if muted { "MUET (activer le son)" } else { "Couper le son" };
                let mute_btn = egui::Button::new(mute_txt).selected(muted);
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui.add(mute_btn).clicked() {
                        self.settings.muted = !self.settings.muted;
                        self.controls.muted.store(self.settings.muted, Ordering::Relaxed);
                    }
                });
            });
            ui.spacing_mut().slider_width = (ui.available_width() - 70.0).max(100.0);
            let r = ui.add(
                egui::Slider::new(&mut self.settings.volume_pct, 0.0..=MAX_VOLUME_PCT)
                    .suffix(" %")
                    .fixed_decimals(0)
                    .step_by(1.0),
            );
            if r.changed() {
                self.controls.set_volume(self.settings.volume_pct / 100.0);
            }
            if self.settings.volume_pct > 100.0 {
                ui.label(egui::RichText::new("Au-delà de 100 % : limiteur doux (tanh) actif.").small().weak());
            }
        });

        // --- Latence --------------------------------------------------------
        ui.add_space(4.0);
        section(ui, |ui| {
            ui.strong("Latence / tampon");
            ui.horizontal_wrapped(|ui| {
                for p in LatencyPreset::ALL {
                    let txt = format!("{} ({:.0} ms)", p.label(), p.target_ms());
                    if ui.selectable_value(&mut self.settings.preset, p, txt).changed() && running {
                        action = Some(Action::Restart);
                    }
                }
            });
        });

        // --- Télémétrie + VU -----------------------------------------------
        ui.add_space(4.0);
        section(ui, |ui| {
            ui.strong("Télémétrie");
            if let Some(engine) = self.engine.as_ref() {
                let t = &engine.tel;
                let i = &engine.info;
                let in_rate_f = i.in_rate as f64 / 1000.0;
                egui::Grid::new("stats").num_columns(2).striped(true).spacing([12.0, 3.0]).show(ui, |ui| {
                    ui.label("Latence estimée");
                    ui.label(egui::RichText::new(format!("{:.1} ms", engine.latency_ms())).strong());
                    ui.end_row();
                    ui.label("Entrée");
                    ui.label(format!("{} · {} ch · {}", fmt_rate(i.in_rate), i.in_ch, i.in_fmt));
                    ui.end_row();
                    ui.label("Sortie");
                    ui.label(format!("{} · {} ch · {}", fmt_rate(i.out_rate), i.out_ch, i.out_fmt));
                    ui.end_row();
                    ui.label("Tampon (actuel / cible)");
                    ui.label(format!(
                        "{:.1} / {:.1} ms",
                        t.fill_frames.load(Ordering::Relaxed) as f64 / in_rate_f,
                        t.target_frames.load(Ordering::Relaxed) as f64 / in_rate_f
                    ));
                    ui.end_row();
                    ui.label("Périodes E / S");
                    ui.label(format!(
                        "{} / {} frames",
                        t.in_period.load(Ordering::Relaxed),
                        t.out_period.load(Ordering::Relaxed),
                    ));
                    ui.end_row();
                    ui.label("Moteur");
                    ui.add(egui::Label::new(egui::RichText::new(&i.backend).small()).wrap());
                    ui.end_row();
                    ui.label("Rééchantillonnage");
                    ui.label(format!("sinc HQ, plat jusqu'à 20 kHz (+{:.2} ms)", i.resampler_delay_ms));
                    ui.end_row();
                    ui.label("Correction dérive");
                    ui.label(format!("{:+} ppm", t.drift_ppm.load(Ordering::Relaxed)));
                    ui.end_row();
                    let u = t.underruns.load(Ordering::Relaxed);
                    let o = t.overruns.load(Ordering::Relaxed);
                    let s = t.resyncs.load(Ordering::Relaxed);
                    ui.label("Glitches");
                    ui.horizontal(|ui| {
                        let col = if u + o + s > 0 { egui::Color32::from_rgb(255, 170, 60) } else { ui.visuals().text_color() };
                        ui.label(egui::RichText::new(format!("{u} coupures · {o} débord. · {s} resync")).color(col));
                        if ui.small_button("Reset").clicked() {
                            action = Some(Action::ResetCounters);
                        }
                    });
                    ui.end_row();
                });
                ui.label(egui::RichText::new(format!("{}  →  {}", i.in_name, i.out_name)).small().weak());
                let tip = egui::Color32::from_rgb(120, 190, 255);
                if i.in_rate != i.out_rate {
                    ui.label(
                        egui::RichText::new(
                            "Astuce : règle les deux périphériques à la même fréquence dans les paramètres son de Windows (un peu moins de latence).",
                        )
                        .small()
                        .color(tip),
                    );
                }
                if t.underruns.load(Ordering::Relaxed) + t.overruns.load(Ordering::Relaxed) + t.resyncs.load(Ordering::Relaxed) > 0 {
                    ui.label(egui::RichText::new("Ça craque ? Passe au preset de latence supérieur.").small().color(tip));
                }
                if self.last_in_change.elapsed() > Duration::from_secs(2) {
                    ui.label(egui::RichText::new("Attention : aucun flux reçu de l'entrée depuis 2 s.").color(egui::Color32::from_rgb(255, 170, 60)));
                }
            } else {
                ui.label(egui::RichText::new("Routage arrêté.").weak());
            }

            ui.add_space(6.0);
            ui.horizontal(|ui| {
                ui.strong("VU-mètre");
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let clip = self.meters.clip_until.is_some_and(|t| Instant::now() < t);
                    let (bg, fg) = if clip {
                        (egui::Color32::from_rgb(220, 30, 30), egui::Color32::WHITE)
                    } else {
                        (egui::Color32::from_gray(45), egui::Color32::from_gray(120))
                    };
                    egui::Frame::new().fill(bg).corner_radius(3.0).inner_margin(egui::Margin::symmetric(6, 1)).show(ui, |ui| {
                        ui.label(egui::RichText::new("CLIP").color(fg).strong().small());
                    });
                });
            });
            draw_meter_bar(ui, "G", &self.meters.l);
            draw_meter_bar(ui, "D", &self.meters.r);
        });

        // --- Options --------------------------------------------------------
        ui.add_space(4.0);
        section(ui, |ui| {
            ui.strong("Options");
            ui.checkbox(&mut self.settings.auto_start, "Démarrer le routage au lancement");
            ui.horizontal(|ui| {
                let mut changed = ui.checkbox(&mut self.settings.hotkey_enabled, "Raccourci global Mute :").changed();
                ui.add_enabled_ui(self.settings.hotkey_enabled, |ui| {
                    changed |= ui.checkbox(&mut self.settings.hotkey_ctrl, "Ctrl").changed();
                    changed |= ui.checkbox(&mut self.settings.hotkey_alt, "Alt").changed();
                    changed |= ui.checkbox(&mut self.settings.hotkey_shift, "Maj").changed();
                    let before = self.settings.hotkey_key;
                    egui::ComboBox::from_id_salt("hk_key")
                        .width(80.0)
                        .selected_text(self.settings.hotkey_key.label())
                        .show_ui(ui, |ui| {
                            for k in HotkeyKey::ALL {
                                ui.selectable_value(&mut self.settings.hotkey_key, k, k.label());
                            }
                        });
                    changed |= before != self.settings.hotkey_key;
                });
                if changed {
                    action = Some(Action::HotkeyChanged);
                }
            });
            if let Some(msg) = &self.hk_status {
                ui.label(egui::RichText::new(msg).color(egui::Color32::from_rgb(255, 170, 60)).small());
            } else if self.settings.hotkey_enabled {
                ui.label(egui::RichText::new(format!("{} bascule Mute, même en jeu.", self.settings.hotkey_label())).small().weak());
            }
            ui.horizontal(|ui| {
                ui.label("Thème :");
                for t in ThemeChoice::ALL {
                    if ui.selectable_value(&mut self.settings.theme, t, t.label()).changed() {
                        ui.ctx().set_theme(t.preference());
                    }
                }
            });
            if ui.checkbox(&mut self.settings.always_on_top, "Toujours au premier plan").changed() {
                ui.ctx()
                    .send_viewport_cmd(egui::ViewportCommand::WindowLevel(window_level(self.settings.always_on_top)));
            }
            if let Some(p) = &self.config_path {
                ui.label(egui::RichText::new(format!("Réglages mémorisés automatiquement : {}", p.display())).small().weak());
            }
        });

        // --- Actions différées (évite les conflits d'emprunt) --------------
        let ctx = ui.ctx().clone();
        match action {
            Some(Action::Start) => {
                self.restart_attempts = 0;
                self.start(&ctx);
            }
            Some(Action::Stop) => {
                self.stop();
                self.status = None;
            }
            Some(Action::Restart) => self.start(&ctx),
            Some(Action::Refresh) => self.refresh_devices(),
            Some(Action::HotkeyChanged) => self.apply_hotkey(),
            Some(Action::ResetCounters) => {
                if let Some(e) = &self.engine {
                    e.tel.reset_counters();
                }
            }
            None => {}
        }
    }
}

impl eframe::App for AudioMonitorApp {
    fn logic(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.poll_engine(ctx);

        // Le raccourci global modifie l'atomique directement : on resynchronise.
        let m = self.controls.muted.load(Ordering::Relaxed);
        if m != self.settings.muted {
            self.settings.muted = m;
        }

        // Sauvegarde automatique (anti-rebond 600 ms).
        if self.settings != self.saved {
            let since = *self.dirty_since.get_or_insert_with(Instant::now);
            let wait = Duration::from_millis(600);
            let el = since.elapsed();
            if el >= wait {
                self.save_now();
            } else {
                ctx.request_repaint_after(wait - el);
            }
        } else {
            self.dirty_since = None;
        }

        // Rendu adaptatif : ~25 FPS seulement si routage actif ET fenêtre visible.
        let minimized = ctx.input(|i| i.viewport().minimized.unwrap_or(false));
        if self.engine.is_some() && !minimized {
            ctx.request_repaint_after(UI_FRAME);
        }
    }

    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        egui::CentralPanel::default().show(ui, |ui| {
            egui::ScrollArea::vertical().auto_shrink([false, false]).show(ui, |ui| self.draw(ui));
        });
    }
}

impl Drop for AudioMonitorApp {
    fn drop(&mut self) {
        self.engine = None;
        if self.settings != self.saved {
            self.save_now();
        }
        self.controls.hotkey_active.store(false, Ordering::Relaxed);
        if let (Some(mgr), Some(hk)) = (self.hk_manager.as_ref(), self.hk_registered.take()) {
            let _ = mgr.unregister(hk);
        }
        GlobalHotKeyEvent::set_event_handler(None::<fn(GlobalHotKeyEvent)>);
    }
}

/// Instance unique : une seconde instance ramène simplement la fenêtre existante au premier plan.
#[cfg(windows)]
mod single_instance {
    use windows::core::{w, PCWSTR};
    use windows::Win32::Foundation::{CloseHandle, GetLastError, ERROR_ALREADY_EXISTS, HANDLE};
    use windows::Win32::System::Threading::CreateMutexW;
    use windows::Win32::UI::WindowsAndMessaging::{FindWindowW, SetForegroundWindow, ShowWindow, SW_RESTORE};

    pub struct Guard(HANDLE);

    impl Drop for Guard {
        fn drop(&mut self) {
            // SAFETY : handle de mutex possédé par ce Guard.
            unsafe {
                let _ = CloseHandle(self.0);
            }
        }
    }

    /// `None` si une autre instance tourne déjà (elle est alors ramenée au premier plan).
    pub fn acquire(title: &str) -> Option<Guard> {
        // SAFETY : appels Win32 simples, chaînes UTF-16 terminées par zéro.
        unsafe {
            let h = CreateMutexW(None, false, w!("Local\\AudioMonitor.SingleInstance")).ok()?;
            if GetLastError() == ERROR_ALREADY_EXISTS {
                let _ = CloseHandle(h);
                let wide: Vec<u16> = title.encode_utf16().chain(std::iter::once(0)).collect();
                if let Ok(hwnd) = FindWindowW(PCWSTR::null(), PCWSTR(wide.as_ptr())) {
                    let _ = ShowWindow(hwnd, SW_RESTORE);
                    let _ = SetForegroundWindow(hwnd);
                }
                return None;
            }
            Some(Guard(h))
        }
    }
}

fn main() {
    #[cfg(windows)]
    let Some(_instance) = single_instance::acquire(APP_NAME) else {
        return;
    };

    let (settings, config_path) = load_settings();
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title(APP_NAME)
            .with_inner_size([460.0, 780.0])
            .with_min_inner_size([400.0, 480.0])
            .with_window_level(window_level(settings.always_on_top)),
        ..Default::default()
    };
    // Pas de console : en cas d'échec fatal de la fenêtre, on quitte silencieusement.
    let _ = eframe::run_native(
        APP_NAME,
        options,
        Box::new(move |cc| Ok(Box::new(AudioMonitorApp::new(cc, settings, config_path)))),
    );
}

// ============================================================================
// Tests du moteur DSP (sans carte son) : `cargo test`
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn make(in_rate: f64, out_rate: f64, target_ms: f64) -> (HeapProd<f32>, OutputProcessor, Arc<Telemetry>) {
        let tel = Arc::new(Telemetry::default());
        let controls = Arc::new(Controls::new(1.0, false));
        let cap = (in_rate * RING_SECONDS) as usize * 2;
        let (prod, cons) = HeapRb::<f32>::new(cap).split();
        let p = OutputProcessor::new(cons, tel.clone(), controls, 2, in_rate, out_rate, target_ms);
        (prod, p, tel)
    }

    /// Simule 120 s : entrée à `in_rate * (1 + drift)` par blocs de `in_block`,
    /// sortie à `out_rate` par blocs de `out_block`, horloge simulée. Vérifie l'absence
    /// de coupure/purge après l'amorçage et la stabilité de la latence.
    fn simulate(in_rate: f64, out_rate: f64, drift: f64, in_block: usize, out_block: usize, target_ms: f64) {
        let (mut prod, mut p, tel) = make(in_rate, out_rate, target_ms);
        let real_in = in_rate * (1.0 + drift);
        let mut t_in = 0.0f64;
        let mut t_out = 0.003f64; // déphasage initial arbitraire
        let mut phase = 0.0f64;
        let mut out = vec![0.0f32; out_block * 2];
        let mut inbuf = vec![0.0f32; in_block * 2];
        let mut fills = Vec::new();
        let mut min_occ = usize::MAX;
        let mut prev = 0.0f32;
        let mut max_jump = 0.0f32;
        while t_out < 120.0 {
            if t_in <= t_out {
                for f in 0..in_block {
                    let v = (phase * 2.0 * std::f64::consts::PI).sin() as f32 * 0.5;
                    phase = (phase + 440.0 / in_rate) % 1.0;
                    inbuf[2 * f] = v;
                    inbuf[2 * f + 1] = v;
                }
                tel.in_period.store(in_block as u32, Ordering::Relaxed);
                prod.push_slice(&inbuf);
                tel.last_in_ns.store((t_in * 1e9) as u64, Ordering::Relaxed);
                t_in += in_block as f64 / real_in;
            } else {
                let now = (t_out * 1e9) as u64;
                p.process_at::<f32>(&mut out, now);
                t_out += out_block as f64 / out_rate;
                if t_out > 0.5 && t_out < 0.52 {
                    tel.reset_counters();
                }
                if t_out > 10.0 {
                    fills.push(tel.fill_frames.load(Ordering::Relaxed) as f64);
                    min_occ = min_occ.min(p.cons.occupied_len() / 2);
                    for f in 0..out_block {
                        max_jump = max_jump.max((out[2 * f] - prev).abs());
                        prev = out[2 * f];
                    }
                } else {
                    prev = out[2 * (out_block - 1)];
                }
            }
        }
        let u = tel.underruns.load(Ordering::Relaxed);
        let s = tel.resyncs.load(Ordering::Relaxed);
        let target = tel.target_frames.load(Ordering::Relaxed) as f64;
        let (mn, mx) = fills.iter().fold((f64::MAX, 0.0f64), |(a, b), &x| (a.min(x), b.max(x)));
        println!(
            "in {in_rate} out {out_rate} drift {drift:+e}: underruns={u} resyncs={s} target={target} fill[{mn}..{mx}] min_occ={min_occ} ppm={}",
            tel.drift_ppm.load(Ordering::Relaxed)
        );
        // Sinus 440 Hz d'amplitude 0.5 : pente max = 2π·440/out_rate·0.5. Aucun clic.
        let max_slope = (2.0 * std::f64::consts::PI * 440.0 / out_rate * 0.5) as f32;
        assert!(max_jump < max_slope * 1.1, "discontinuité audio : {max_jump} > {max_slope}");
        assert_eq!(u, 0, "coupures détectées");
        assert_eq!(s, 0, "purges détectées");
        assert!(mx < target * 1.25 && mn > target * 0.75, "latence instable");
        // La correction doit converger vers la dérive réelle (±50 ppm).
        let ppm = tel.drift_ppm.load(Ordering::Relaxed) as f64;
        assert!((ppm - drift * 1e6).abs() < 50.0, "correction de dérive incorrecte");
    }

    #[test]
    fn same_rate_with_drift() {
        simulate(48_000.0, 48_000.0, 2e-4, 480, 480, 10.0);
        simulate(48_000.0, 48_000.0, -2e-4, 480, 480, 10.0);
        simulate(48_000.0, 48_000.0, 3e-5, 128, 128, 4.0);
        simulate(48_000.0, 48_000.0, -3e-5, 480, 144, 4.0);
    }

    #[test]
    fn resample_44_to_48_and_96_to_48() {
        simulate(44_100.0, 48_000.0, 1e-4, 441, 480, 10.0);
        simulate(96_000.0, 48_000.0, -1e-4, 960, 480, 20.0);
        simulate(48_000.0, 44_100.0, 5e-5, 128, 441, 4.0);
    }

    /// Ajuste a·sin + b·cos (moindres carrés) et renvoie (amplitude, SNR en dB).
    fn fit_snr(y: &[f32], w: f64) -> (f64, f64) {
        let (mut ss, mut sc, mut cc, mut ys, mut yc) = (0.0, 0.0, 0.0, 0.0, 0.0);
        for (n, &v) in y.iter().enumerate() {
            let (s, c) = (w * n as f64).sin_cos();
            ss += s * s;
            sc += s * c;
            cc += c * c;
            ys += v as f64 * s;
            yc += v as f64 * c;
        }
        let det = ss * cc - sc * sc;
        let a = (ys * cc - yc * sc) / det;
        let b = (yc * ss - ys * sc) / det;
        let mut err = 0.0;
        let mut sig = 0.0;
        for (n, &v) in y.iter().enumerate() {
            let (s, c) = (w * n as f64).sin_cos();
            let fit = a * s + b * c;
            sig += fit * fit;
            err += (v as f64 - fit).powi(2);
        }
        ((a * a + b * b).sqrt(), 10.0 * (sig / err.max(1e-30)).log10())
    }

    /// Rééchantillonne un sinus pur à ratio fixe et mesure amplitude + SNR.
    fn resample_quality(in_rate: f64, out_rate: f64, corr: f64, f: f64) -> (f64, f64, f64) {
        let (mut prod, mut p, _tel) = make(in_rate, out_rate, 10.0);
        let n_in = (in_rate * 0.4) as usize;
        let mut input = Vec::with_capacity(n_in * 2);
        let mut mono = Vec::with_capacity(n_in);
        for i in 0..n_in {
            let x = (0.5 * (2.0 * std::f64::consts::PI * f * i as f64 / in_rate).sin()) as f32;
            input.push(x);
            input.push(x);
            mono.push(x);
        }
        prod.push_slice(&input);
        let step = in_rate / out_rate * (1.0 + corr);
        for _ in 0..p.sinc.taps {
            p.pull_frame();
        }
        let mut out = Vec::new();
        while out.len() < 8192 + 2000 {
            out.push(p.interpolate().0);
            p.frac += step;
            while p.frac >= 1.0 {
                p.frac -= 1.0;
                assert!(p.pull_frame());
            }
        }
        let w = 2.0 * std::f64::consts::PI * f / in_rate * step;
        let (amp, snr) = fit_snr(&out[2000..], w);
        // Référence : ancienne interpolation cubique (Hermite) sur le même signal.
        let mut herm = Vec::new();
        let mut pos = 2.0f64;
        while herm.len() < 8192 + 2000 {
            let i = pos as usize;
            let t = (pos - i as f64) as f32;
            let (xm1, x0, x1, x2) = (mono[i - 1], mono[i], mono[i + 1], mono[i + 2]);
            let c1 = 0.5 * (x1 - xm1);
            let c2 = xm1 - 2.5 * x0 + 2.0 * x1 - 0.5 * x2;
            let c3 = 0.5 * (x2 - xm1) + 1.5 * (x0 - x1);
            herm.push(((c3 * t + c2) * t + c1) * t + x0);
            pos += step;
        }
        let (_, snr_h) = fit_snr(&herm[2000..], w);
        (amp, snr, snr_h)
    }

    #[test]
    fn resampler_quality_full_band() {
        for &(ir, or, corr) in &[
            (48_000.0, 48_000.0, 1e-4),
            (48_000.0, 48_000.0, -3e-5),
            (44_100.0, 48_000.0, 0.0),
            (48_000.0, 44_100.0, 0.0),
            (96_000.0, 48_000.0, 0.0),
        ] {
            for &f in &[100.0, 1_000.0, 10_000.0, 18_000.0, 20_000.0] {
                let (amp, snr, snr_h) = resample_quality(ir, or, corr, f);
                let db = 20.0 * (amp / 0.5).log10();
                println!("{ir} -> {or} ({corr:+e}) {f:>6} Hz : gain {db:+.4} dB, SNR {snr:.1} dB (ancien cubique : {snr_h:.1} dB)");
                assert!(db.abs() < 0.02, "gain non plat : {db} dB à {f} Hz");
                assert!(snr > 85.0, "SNR insuffisant : {snr} dB à {f} Hz");
            }
        }
    }

    #[test]
    fn downsample_rejects_aliases() {
        // 30 kHz en 96 → 48 kHz : doit être supprimé (sinon repliement audible à 18 kHz).
        let (mut prod, mut p, _tel) = make(96_000.0, 48_000.0, 10.0);
        let n_in = 38_000;
        let mut input = Vec::with_capacity(n_in * 2);
        for i in 0..n_in {
            let x = (0.5 * (2.0 * std::f64::consts::PI * 30_000.0 * i as f64 / 96_000.0).sin()) as f32;
            input.push(x);
            input.push(x);
        }
        prod.push_slice(&input);
        for _ in 0..p.sinc.taps {
            p.pull_frame();
        }
        let mut peak = 0.0f32;
        for n in 0..12_000 {
            let v = p.interpolate().0;
            if n > 1000 {
                peak = peak.max(v.abs());
            }
            p.frac += 2.0;
            while p.frac >= 1.0 {
                p.frac -= 1.0;
                assert!(p.pull_frame());
            }
        }
        let db = 20.0 * (peak as f64 / 0.5).log10();
        for (i, o) in [(48_000.0, 48_000.0), (44_100.0, 48_000.0), (48_000.0, 44_100.0), (96_000.0, 48_000.0), (96_000.0, 96_000.0)] {
            let t = SincTable::new(i, o);
            println!("{i} -> {o} : {} taps, retard {:.2} ms", t.taps, t.delay_frames() as f64 / i * 1000.0);
        }
        println!("Repliement 30 kHz (96 -> 48 kHz) : {db:.1} dB");
        assert!(db < -80.0, "réjection insuffisante : {db} dB");
    }

    /// Coût CPU du callback de sortie : `cargo test --release cpu_cost -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn cpu_cost() {
        for (ir, or) in [(48_000.0, 48_000.0), (44_100.0, 48_000.0), (96_000.0, 48_000.0)] {
            let (mut prod, mut p, tel) = make(ir, or, 10.0);
            let block = 128usize;
            let mut out = vec![0.0f32; block * 2];
            let inbuf = vec![0.1f32; 4096 * 2];
            let seconds = 20.0;
            let mut t_out = 0.0;
            let mut t_in = 0.0;
            let mut busy = Duration::ZERO;
            while t_out < seconds {
                while t_in <= t_out {
                    prod.push_slice(&inbuf[..((block as f64 * ir / or) as usize + 1) * 2]);
                    t_in += ((block as f64 * ir / or) as usize + 1) as f64 / ir;
                    tel.last_in_ns.store((t_in * 1e9) as u64, Ordering::Relaxed);
                }
                let t0 = Instant::now();
                p.process_at::<f32>(&mut out, (t_out * 1e9) as u64);
                busy += t0.elapsed();
                t_out += block as f64 / or;
            }
            println!("{ir} -> {or} : {:.3} % d'un cœur", busy.as_secs_f64() / seconds * 100.0);
        }
    }

    #[test]
    fn soft_clip_bounded() {
        for i in -300..=300 {
            let x = i as f32 / 100.0;
            let y = soft_clip(x);
            assert!(y.abs() <= 1.0);
            if x.abs() <= 0.8 {
                assert_eq!(x, y);
            }
        }
    }
}
