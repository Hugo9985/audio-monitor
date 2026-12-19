# audio-monitor

Monitoring audio temps réel ultra-léger pour Windows, écrit en Rust : récupère le son d'une
carte d'acquisition (périphérique d'entrée) et le renvoie vers un casque ou des haut-parleurs,
avec une faible latence. Bien plus léger qu'OBS quand on veut seulement écouter.

## Fonctionnalités

- Moteur WASAPI natif `IAudioClient3` : mode partagé à période minimale du pilote (souvent ~3 ms
  au lieu de 10 ms), threads en priorité temps réel MMCSS « Pro Audio ». Repli automatique sur
  `cpal` si le pilote ne le permet pas.
- Aucune allocation ni verrou dans les threads audio (ring buffer SPSC lock-free + atomiques).
- Compensation de la dérive d'horloge entre les deux cartes (régulateur PI sur le remplissage du
  tampon) : latence stable sur de longues sessions.
- Rééchantillonneur sinc fenêtré (Kaiser) : réponse plate jusqu'à 20 kHz (±0,001 dB), SNR > 99 dB,
  repliement < −100 dB, pour moins de 1 % d'un cœur. Conversion automatique des fréquences
  (44,1 / 48 / 96 kHz…), des canaux (mono ↔ stéréo) et des formats d'échantillons.
- Volume de 0 à 150 % avec limiteur doux (`tanh`) au-delà de 100 %, bouton Mute.
- Presets de latence : Ultra-Faible, Faible, Équilibré, Stable.
- Télémétrie : latence estimée, formats, remplissage du tampon, correction de dérive, compteur de
  glitches (avec Reset), VU-mètre stéréo avec maintien de crête et alerte de saturation.
- Raccourci clavier global pour Mute (F9 par défaut, configurable), même en jeu.
- Réglages sauvegardés automatiquement en JSON (à côté de l'exe, sinon dans `%APPDATA%\AudioMonitor`).
- Thème Système / Sombre / Clair, option « Toujours au premier plan », instance unique (relancer
  l'exe ramène la fenêtre existante), conseils contextuels (fréquences différentes, craquements).
- Interface `egui` sans console, qui ne se redessine que si nécessaire (~25 FPS quand le routage
  tourne et que la fenêtre est visible, rien sinon).

## Compiler

Prérequis : Rust 1.95 ou plus récent (`rustup update`) et les outils de build MSVC.

```bash
cargo build --release
```

L'exécutable se trouve dans `target\release\audio_monitor.exe`.

Les tests du moteur audio (simulation de dérive, qualité du rééchantillonnage mesurée, absence de
clics, anti-repliement) se lancent avec :

```bash
cargo test --release
```

## Intégration continue

Le workflow `.github/workflows/build.yml` compile et teste le projet sur `windows-latest` à chaque
push, puis publie `audio_monitor.exe` comme artefact téléchargeable.
