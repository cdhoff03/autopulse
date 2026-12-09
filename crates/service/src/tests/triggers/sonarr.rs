#[cfg(test)]
mod tests {
    use crate::{settings::triggers::sonarr::SonarrRequest, settings::triggers::TriggerRequest};

    #[test]
    fn intent_maps_sonarr_variants_without_changing_legacy_paths() {
        use autopulse_database::models::EventKind;

        let request = SonarrRequest::from_json(serde_json::json!({
            "eventType": "Rename",
            "series": { "path": "/TV/Show" },
            "renamedEpisodeFiles": [{
                "previousPath": "/TV/Show/old.mkv",
                "relativePath": "new.mkv"
            }]
        }))
        .unwrap();
        assert_eq!(
            request.paths(),
            vec![
                ("/TV/Show/old.mkv".into(), false),
                ("/TV/Show/new.mkv".into(), true),
            ]
        );
        assert_eq!(
            request.paths_with_kind(),
            vec![
                ("/TV/Show/old.mkv".into(), false, EventKind::Remove),
                ("/TV/Show/new.mkv".into(), true, EventKind::Add),
            ]
        );

        let unknown =
            SonarrRequest::from_json(serde_json::json!({ "eventType": "OtherEvent" })).unwrap();
        assert!(unknown.paths_with_kind().is_empty());
    }

    #[test]
    fn same_name_sonarr_upgrade_keeps_add_and_other_removals() {
        use autopulse_database::models::EventKind;

        let upgrade = SonarrRequest::from_json(serde_json::json!({
            "eventType": "Download",
            "series": { "path": "/TV/Show" },
            "episodeFile": { "relativePath": "S01E01.mkv" },
            "deletedFiles": [
                { "relativePath": "S01E01.mkv" },
                { "relativePath": "S01E01.old.mkv" }
            ]
        }))
        .unwrap();
        assert_eq!(
            upgrade.paths_with_kind(),
            vec![
                ("/TV/Show/S01E01.mkv".into(), true, EventKind::Add),
                ("/TV/Show/S01E01.old.mkv".into(), false, EventKind::Remove),
            ]
        );
    }

    #[test]
    fn test_from_json_test() {
        let json = serde_json::json!({
            "eventType": "Test"
        });

        let sonarr_request = SonarrRequest::from_json(json).unwrap();

        assert!(matches!(sonarr_request, SonarrRequest::Test));
    }

    #[test]
    fn test_from_json_episode_file_delete() {
        let json = serde_json::json!({
            "eventType": "EpisodeFileDelete",
            "episodeFile": {
                "relativePath": "Season 2/Westworld.S02E01.mkv"
            },
            "series": {
                "path": "/TV/Westworld"
            }
        });

        let sonarr_request = SonarrRequest::from_json(json).unwrap();

        if let SonarrRequest::EpisodeFileDelete {
            episode_file,
            series,
        } = sonarr_request.clone()
        {
            assert_eq!(episode_file.relative_path, "Season 2/Westworld.S02E01.mkv");
            assert_eq!(series.path, "/TV/Westworld");
            assert_eq!(
                sonarr_request.paths(),
                vec![(
                    "/TV/Westworld/Season 2/Westworld.S02E01.mkv".to_string(),
                    false
                )]
            );
        } else {
            panic!("Unexpected variant");
        }
    }

    #[test]
    fn test_from_json_rename() {
        let json = serde_json::json!({
            "eventType": "Rename",
            "series": {
                "path": "/TV/Westworld [imdb:tt0475784]"
            },
            "renamedEpisodeFiles": [
                {
                    "previousPath": "/TV/Westworld/Season 1/Westworld.S01E01.mkv",
                    "relativePath": "Season 1/Westworld.S01E01.mkv"
                },
                {
                    "previousPath": "/TV/Westworld/Season 1/Westworld.S01E02.mkv",
                    "relativePath": "Season 1/Westworld.S01E02.mkv"
                },
                {
                    "previousPath": "/TV/Westworld/Season 2/Westworld.S01E02.mkv",
                    "relativePath": "Season 2/Westworld.S02E01.mkv"
                }
            ]
        });

        let sonarr_request = SonarrRequest::from_json(json).unwrap();

        if let SonarrRequest::Rename {
            series,
            renamed_episode_files,
        } = sonarr_request.clone()
        {
            assert_eq!(series.path, "/TV/Westworld [imdb:tt0475784]");
            assert_eq!(renamed_episode_files.len(), 3);
            assert_eq!(
                sonarr_request.paths(),
                vec![
                    (
                        "/TV/Westworld/Season 1/Westworld.S01E01.mkv".to_string(),
                        false
                    ),
                    (
                        "/TV/Westworld [imdb:tt0475784]/Season 1/Westworld.S01E01.mkv".to_string(),
                        true
                    ),
                    (
                        "/TV/Westworld/Season 1/Westworld.S01E02.mkv".to_string(),
                        false
                    ),
                    (
                        "/TV/Westworld [imdb:tt0475784]/Season 1/Westworld.S01E02.mkv".to_string(),
                        true
                    ),
                    (
                        "/TV/Westworld/Season 2/Westworld.S01E02.mkv".to_string(),
                        false
                    ),
                    (
                        "/TV/Westworld [imdb:tt0475784]/Season 2/Westworld.S02E01.mkv".to_string(),
                        true
                    )
                ]
            );
        } else {
            panic!("Unexpected variant");
        }
    }

    #[test]
    fn test_from_json_series_delete() {
        let json = serde_json::json!({
            "eventType": "SeriesDelete",
            "series": {
                "path": "/TV/Westworld"
            }
        });

        let sonarr_request = SonarrRequest::from_json(json).unwrap();

        if let SonarrRequest::SeriesDelete { series } = sonarr_request.clone() {
            assert_eq!(series.path, "/TV/Westworld");
            assert_eq!(
                sonarr_request.paths(),
                vec![("/TV/Westworld".to_string(), false)]
            );
        } else {
            panic!("Unexpected variant");
        }
    }

    #[test]
    fn test_from_json_download() {
        let json = serde_json::json!({
            "eventType": "Download",
            "episodeFile": {
                "relativePath": "Season 1/Westworld.S01E01.mkv"
            },
            "series": {
                "path": "/TV/Westworld"
            }
        });

        let sonarr_request = SonarrRequest::from_json(json).unwrap();

        if let SonarrRequest::Download {
            episode_file,
            series,
            ..
        } = sonarr_request.clone()
        {
            assert_eq!(
                episode_file.unwrap().relative_path,
                "Season 1/Westworld.S01E01.mkv"
            );
            assert_eq!(series.path, "/TV/Westworld");
            assert_eq!(
                sonarr_request.paths(),
                vec![(
                    "/TV/Westworld/Season 1/Westworld.S01E01.mkv".to_string(),
                    true
                )]
            );
        } else {
            panic!("Unexpected variant");
        }
    }

    #[test]
    fn test_from_json_download_import_complete() {
        let json = serde_json::json!({
            "eventType": "Download",
            "episodeFiles": [
                { "relativePath": "Season 1/Westworld.S01E01.mkv" },
                { "relativePath": "Season 1/Westworld.S01E02.mkv" }
            ],
            "series": {
                "path": "/TV/Westworld"
            }
        });

        let sonarr_request = SonarrRequest::from_json(json).unwrap();

        if let SonarrRequest::Download {
            episode_file,
            episode_files,
            series,
            ..
        } = sonarr_request.clone()
        {
            assert!(episode_file.is_none());
            assert_eq!(episode_files.len(), 2);
            assert_eq!(series.path, "/TV/Westworld");
            assert_eq!(
                sonarr_request.paths(),
                vec![
                    (
                        "/TV/Westworld/Season 1/Westworld.S01E01.mkv".to_string(),
                        true
                    ),
                    (
                        "/TV/Westworld/Season 1/Westworld.S01E02.mkv".to_string(),
                        true
                    )
                ]
            );
        } else {
            panic!("Unexpected variant");
        }
    }

    #[test]
    fn test_from_json_unknown_event_type() {
        let json = serde_json::json!({
            "eventType": "Grab",
            "series": { "path": "/TV/Westworld" }
        });

        let sonarr_request = SonarrRequest::from_json(json).unwrap();
        assert!(matches!(sonarr_request, SonarrRequest::Other));
        assert_eq!(sonarr_request.paths(), vec![]);
    }
}
