use crate::profiles::{AppSettings, PolicyKind};
use eframe::egui;
use egui_extras::{Column, TableBuilder};
use fairsync_core::{
    CompareMode, DeletionPolicy, EntryKind, FileEntry, SyncMode, TokenStore, VersioningStyle,
};

#[derive(Default)]
pub struct ModalState {
    pub show_cmp_settings: bool,
    pub show_filter_settings: bool,
    pub show_sync_settings: bool,
    pub show_preferences: bool,
    pub show_oauth: bool,
    pub show_ls: bool,
    pub show_about: bool,
}

pub fn render_cmp_settings_modal(
    ctx: &egui::Context,
    open: &mut bool,
    compare_mode: &mut CompareMode,
    settings: &mut AppSettings,
    on_save: &dyn Fn(&AppSettings),
) {
    if !*open {
        return;
    }
    let mut keep = true;
    egui::Window::new("⚖ Comparison Settings (F6)")
        .open(&mut keep)
        .resizable(false)
        .collapsible(false)
        .show(ctx, |ui| {
            ui.label(egui::RichText::new("Select a comparison variant:").strong());
            ui.add_space(4.0);
            ui.radio_value(compare_mode, CompareMode::TimeAndSize, "File time and size (Fastest)");
            ui.radio_value(compare_mode, CompareMode::SizeOnly, "File size only");
            ui.radio_value(compare_mode, CompareMode::ContentHash, "File content (SHA-256 hash)");
            ui.separator();
            ui.horizontal(|ui| {
                ui.label("Modification time tolerance (sec):");
                if ui
                    .add(egui::Slider::new(&mut settings.mtime_tolerance_secs, 0..=10))
                    .changed()
                {
                    on_save(settings);
                }
            });
        });
    if !keep {
        *open = false;
    }
}

pub fn render_filter_settings_modal(
    ctx: &egui::Context,
    open: &mut bool,
    exclude_globs: &mut String,
    include_globs: &mut String,
    ignore_hidden: &mut bool,
) {
    if !*open {
        return;
    }
    let mut keep = true;
    egui::Window::new("🔍 Filter Settings (F7)")
        .open(&mut keep)
        .resizable(false)
        .collapsible(false)
        .show(ctx, |ui| {
            ui.label("Include glob patterns (comma-separated, empty = all):");
            ui.add(egui::TextEdit::multiline(include_globs).desired_rows(2).desired_width(380.0));
            ui.add_space(6.0);
            ui.label("Exclude glob patterns (comma-separated):");
            ui.add(egui::TextEdit::multiline(exclude_globs).desired_rows(3).desired_width(380.0));
            ui.add_space(6.0);
            ui.checkbox(ignore_hidden, "Ignore hidden files and folders (starting with '.')");
        });
    if !keep {
        *open = false;
    }
}

#[allow(clippy::too_many_arguments)]
pub fn render_sync_settings_modal(
    ctx: &egui::Context,
    open: &mut bool,
    sync_mode: &mut SyncMode,
    policy_kind: &mut PolicyKind,
    balanced_cpu_pct: &mut f32,
    fixed_workers: &mut usize,
    custom_pair_id: &mut String,
    deletion_policy: &mut DeletionPolicy,
    versioning_style: &mut VersioningStyle,
    versioning_folder: &mut String,
    settings: &mut AppSettings,
    on_save: &dyn Fn(&AppSettings),
) {
    if !*open {
        return;
    }
    let mut keep = true;
    egui::Window::new("🔄 Synchronization Settings (F8)")
        .open(&mut keep)
        .resizable(false)
        .collapsible(false)
        .show(ctx, |ui| {
            ui.label(egui::RichText::new("Synchronization Variant:").strong());
            ui.radio_value(
                sync_mode,
                SyncMode::TwoWay,
                "Two-Way — Identify and propagate changes on both sides (SQLite DB)",
            );
            ui.radio_value(
                sync_mode,
                SyncMode::Mirror,
                "Mirror — Create a mirror backup of Left folder in Right folder (overwrites & deletes extras)",
            );
            ui.radio_value(
                sync_mode,
                SyncMode::Update,
                "Update — Incremental: copy only new and updated files to Right folder (never deletes)",
            );
            ui.radio_value(
                sync_mode,
                SyncMode::Copy,
                "Copy — Incremental: copy missing/changed Left files to Right (no deletes)",
            );

            ui.separator();
            ui.label(egui::RichText::new("Multi-Thread Adaptive Worker Policy:").strong());
            ui.horizontal(|ui| {
                ui.radio_value(policy_kind, PolicyKind::AutoMax, "Auto (Max Resources)");
                ui.radio_value(policy_kind, PolicyKind::Balanced, "Balanced (CPU Cap)");
                ui.radio_value(policy_kind, PolicyKind::Fixed, "Fixed");
            });
            if *policy_kind == PolicyKind::Balanced {
                ui.add(egui::Slider::new(balanced_cpu_pct, 20.0..=95.0).suffix("% CPU"));
            } else if *policy_kind == PolicyKind::Fixed {
                ui.add(egui::Slider::new(fixed_workers, 1..=64).suffix(" workers"));
            }

            ui.separator();
            ui.label(egui::RichText::new("Delete / Overwrite Files:").strong());
            ui.radio_value(
                deletion_policy,
                DeletionPolicy::Permanent,
                "Permanent — Overwrite and delete old files directly",
            );
            ui.radio_value(
                deletion_policy,
                DeletionPolicy::Versioning,
                "Versioning — Move overwritten/deleted files to a versioning folder",
            );
            if *deletion_policy == DeletionPolicy::Versioning {
                ui.horizontal(|ui| {
                    ui.label("Versioning folder:");
                    ui.add(
                        egui::TextEdit::singleline(versioning_folder)
                            .hint_text("/path/to/versions")
                            .desired_width(240.0),
                    );
                    if ui.button("Browse...").clicked()
                        && let Some(dir) = rfd::FileDialog::new().pick_folder()
                    {
                        *versioning_folder = dir.display().to_string();
                    }
                });
                ui.horizontal(|ui| {
                    ui.label("Naming convention:");
                    egui::ComboBox::from_id_salt("versioning_style")
                        .selected_text(match versioning_style {
                            VersioningStyle::TimestampFolder => "Time stamp [Folder]",
                            VersioningStyle::TimestampFile => "Time stamp [File]",
                            VersioningStyle::Replace => "Replace (latest only)",
                        })
                        .show_ui(ui, |ui| {
                            ui.selectable_value(
                                versioning_style,
                                VersioningStyle::TimestampFolder,
                                "Time stamp [Folder] (YYYY-MM-DD HHMMSS/file)",
                            );
                            ui.selectable_value(
                                versioning_style,
                                VersioningStyle::TimestampFile,
                                "Time stamp [File] (file YYYY-MM-DD HHMMSS.ext)",
                            );
                            ui.selectable_value(
                                versioning_style,
                                VersioningStyle::Replace,
                                "Replace (keep latest old copy)",
                            );
                        });
                });
            }

            ui.separator();
            ui.horizontal(|ui| {
                ui.label("Pair ID (Two-Way DB key):");
                ui.add(
                    egui::TextEdit::singleline(custom_pair_id)
                        .hint_text("auto-generated if empty")
                        .desired_width(220.0),
                );
            });
            if ui
                .checkbox(
                    &mut settings.cleanup_temp_files,
                    "Clean up leftover .fairsync_tmp staging files",
                )
                .changed()
            {
                on_save(settings);
            }
        });
    if !keep {
        *open = false;
    }
}

pub fn render_preferences_modal(
    ctx: &egui::Context,
    open: &mut bool,
    settings: &mut AppSettings,
    on_theme_change: &dyn Fn(bool),
    on_save: &dyn Fn(&AppSettings),
) {
    if !*open {
        return;
    }
    let mut keep = true;
    egui::Window::new("⚙ Preferences (Ctrl+,)")
        .open(&mut keep)
        .resizable(false)
        .collapsible(false)
        .show(ctx, |ui| {
            ui.label("Saved in ~/.config/fairsync/settings.json.");
            ui.add_space(6.0);
            egui::Grid::new("prefs_grid").num_columns(2).show(ui, |ui| {
                ui.label("Theme:");
                ui.horizontal(|ui| {
                    if ui.selectable_label(settings.dark_mode, "🌙 Dark").clicked() {
                        settings.dark_mode = true;
                        on_theme_change(true);
                        on_save(settings);
                    }
                    if ui.selectable_label(!settings.dark_mode, "☀ Light").clicked() {
                        settings.dark_mode = false;
                        on_theme_change(false);
                        on_save(settings);
                    }
                });
                ui.end_row();

                ui.label("Small-file threshold (KiB):");
                if ui
                    .add(egui::Slider::new(&mut settings.small_file_threshold_kib, 64..=16384))
                    .changed()
                {
                    on_save(settings);
                }
                ui.end_row();

                ui.label("Max large-file workers:");
                if ui
                    .add(egui::Slider::new(&mut settings.max_large_file_workers, 1..=16))
                    .changed()
                {
                    on_save(settings);
                }
                ui.end_row();

                ui.label("SQLite State DB path:");
                ui.horizontal(|ui| {
                    if ui
                        .add(
                            egui::TextEdit::singleline(&mut settings.custom_db_path)
                                .hint_text("~/.local/share/fairsync/state.db")
                                .desired_width(220.0),
                        )
                        .changed()
                    {
                        on_save(settings);
                    }
                    if ui.button("Browse...").clicked()
                        && let Some(p) = rfd::FileDialog::new()
                            .set_file_name("state.db")
                            .save_file()
                    {
                        settings.custom_db_path = p.display().to_string();
                        on_save(settings);
                    }
                });
                ui.end_row();
            });
            ui.add_space(6.0);
            if ui
                .checkbox(
                    &mut settings.ignore_google_workspace_docs,
                    "Ignore native Google Docs/Sheets/Slides",
                )
                .changed()
            {
                on_save(settings);
            }
        });
    if !keep {
        *open = false;
    }
}

#[allow(clippy::too_many_arguments)]
pub fn render_oauth_modal(
    ctx: &egui::Context,
    open: &mut bool,
    account: &mut String,
    client_id: &mut String,
    client_secret: &mut String,
    oauth_url: &str,
    oauth_status: &str,
    oauth_busy: bool,
    on_start: &mut dyn FnMut(),
) {
    if !*open {
        return;
    }
    let mut keep = true;
    egui::Window::new("🔑 Google Drive OAuth 2.0 Authorization")
        .open(&mut keep)
        .resizable(false)
        .collapsible(false)
        .show(ctx, |ui| {
            ui.label("Credentials are saved locally in ~/.config/fairsync/fairsync.env (0600).");
            ui.add_space(6.0);
            egui::Grid::new("oauth_grid").num_columns(2).show(ui, |ui| {
                ui.label("Account label:");
                ui.text_edit_singleline(account);
                ui.end_row();
                ui.label("Client ID:");
                ui.add(egui::TextEdit::singleline(client_id).desired_width(340.0));
                ui.end_row();
                ui.label("Client Secret:");
                ui.add(
                    egui::TextEdit::singleline(client_secret)
                        .password(true)
                        .desired_width(340.0),
                );
                ui.end_row();
            });
            ui.add_space(8.0);
            ui.horizontal(|ui| {
                if ui
                    .add_enabled(!oauth_busy, egui::Button::new("Start OAuth2 Login"))
                    .clicked()
                {
                    on_start();
                }
                if TokenStore::load(account.trim()).ok().flatten().is_some() {
                    ui.colored_label(egui::Color32::LIGHT_GREEN, "Token stored ✓");
                }
            });
            if !oauth_url.is_empty() {
                ui.add_space(6.0);
                ui.label("Open this URL in your browser:");
                let mut url_ro = oauth_url.to_string();
                ui.add(
                    egui::TextEdit::multiline(&mut url_ro)
                        .desired_rows(2)
                        .desired_width(420.0),
                );
            }
            if !oauth_status.is_empty() {
                ui.add_space(4.0);
                ui.label(oauth_status);
            }
        });
    if !keep {
        *open = false;
    }
}

pub fn render_about_modal(ctx: &egui::Context, open: &mut bool) {
    if !*open {
        return;
    }
    let mut keep = true;
    egui::Window::new("About FairSync")
        .open(&mut keep)
        .resizable(false)
        .collapsible(false)
        .show(ctx, |ui| {
            ui.heading("FairSync v0.1.0");
            ui.label("100% Rust multi-threaded file synchronization & backup.");
            ui.add_space(4.0);
            ui.label("• Adaptive AIMD worker scaling up to full system utilization");
            ui.label("• Transactional zero-copy (copy_file_range) local transfers");
            ui.label("• Native Google Drive API v3 + OAuth2 PKCE + SQLite state");
        });
    if !keep {
        *open = false;
    }
}

#[allow(clippy::too_many_arguments)]
pub fn render_ls_modal(
    ctx: &egui::Context,
    open: &mut bool,
    target: &mut String,
    entries: &[FileEntry],
    status: &str,
    busy: bool,
    on_scan: &mut dyn FnMut(),
    on_export_json: &mut dyn FnMut(),
) {
    if !*open {
        return;
    }
    let mut keep = true;
    egui::Window::new("📂 Target Browser (ls)")
        .open(&mut keep)
        .default_size([640.0, 420.0])
        .collapsible(false)
        .show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.label("Target:");
                ui.add(
                    egui::TextEdit::singleline(target)
                        .hint_text("/path/to/dir or gdrive:root")
                        .desired_width(340.0),
                );
                if ui.button("Browse...").clicked()
                    && let Some(dir) = rfd::FileDialog::new().pick_folder()
                {
                    *target = dir.display().to_string();
                }
                if ui
                    .add_enabled(!busy, egui::Button::new("List (ls)"))
                    .clicked()
                {
                    on_scan();
                }
                if ui
                    .add_enabled(!entries.is_empty(), egui::Button::new("Export JSON"))
                    .clicked()
                {
                    on_export_json();
                }
            });
            if !status.is_empty() {
                ui.label(egui::RichText::new(status).small());
            }
            ui.separator();

            TableBuilder::new(ui)
                .striped(true)
                .resizable(true)
                .column(Column::initial(60.0).at_least(50.0))
                .column(Column::initial(95.0).at_least(70.0))
                .column(Column::remainder().at_least(260.0))
                .header(22.0, |mut h| {
                    h.col(|ui| {
                        ui.strong("Kind");
                    });
                    h.col(|ui| {
                        ui.strong("Size");
                    });
                    h.col(|ui| {
                        ui.strong("Relative Path");
                    });
                })
                .body(|body| {
                    body.rows(20.0, entries.len(), |mut row| {
                        let e = &entries[row.index()];
                        row.col(|ui| {
                            let tag = match e.kind {
                                EntryKind::Directory => "<DIR>",
                                EntryKind::Symlink => "<LNK>",
                                EntryKind::File => "FILE",
                            };
                            ui.monospace(tag);
                        });
                        row.col(|ui| {
                            ui.monospace(format!("{}", e.size));
                        });
                        row.col(|ui| {
                            ui.label(&e.rel_path);
                        });
                    });
                });
        });
    if !keep {
        *open = false;
    }
}
