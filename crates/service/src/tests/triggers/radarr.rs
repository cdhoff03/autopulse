#[cfg(test)]
mod tests {
    use crate::{settings::triggers::radarr::RadarrRequest, settings::triggers::TriggerRequest};

    #[test]
    fn intent_maps_radarr_variants_and_keeps_directory_rename_unknown() {
        use autopulse_database::models::EventKind;

        let download = RadarrRequest::from_json(serde_json::json!({
            "eventType": "Download",
            "movieFile": { "relativePath": "new.mkv" },
            "movie": { "folderPath": "/Movies/Film" },
            "deletedFiles": [{ "relativePath": "old.mkv" }]
        }))
        .unwrap();
        assert_eq!(
            download.paths_with_kind(),
            vec![
                ("/Movies/Film/new.mkv".into(), true, EventKind::Add),
                ("/Movies/Film/old.mkv".into(), false, EventKind::Remove),
            ]
        );

        let rename = RadarrRequest::from_json(serde_json::json!({
            "eventType": "Rename", "movie": { "folderPath": "/Movies/Film" }
        }))
        .unwrap();
        assert_eq!(
            rename.paths_with_kind(),
            vec![("/Movies/Film".into(), true, EventKind::Unknown),]
        );
    }

    #[test]
    fn same_name_radarr_upgrade_keeps_add_and_legacy_paths() {
        use autopulse_database::models::EventKind;

        let upgrade = RadarrRequest::from_json(serde_json::json!({
            "eventType": "Download",
            "movieFile": { "relativePath": "Film.mkv" },
            "movie": { "folderPath": "/Movies/Film" },
            "deletedFiles": [{ "relativePath": "Film.mkv" }]
        }))
        .unwrap();
        assert_eq!(
            upgrade.paths_with_kind(),
            vec![("/Movies/Film/Film.mkv".into(), true, EventKind::Add)]
        );
        assert_eq!(
            upgrade.paths(),
            vec![
                ("/Movies/Film/Film.mkv".into(), true),
                ("/Movies/Film/Film.mkv".into(), false),
            ]
        );
    }

    #[test]
    fn test_from_json_test() {
        let json = serde_json::json!({
            "eventType": "Test"
        });

        let radarr_request = RadarrRequest::from_json(json).unwrap();

        assert!(matches!(radarr_request, RadarrRequest::Test));
    }

    #[test]
    fn test_from_json_download() {
        let json = serde_json::json!({
            "eventType": "Download",
            "movieFile": {
                "relativePath": "Interstellar.2014.UHD.BluRay.2160p.REMUX.mkv"
            },
            "movie": {
                "folderPath": "/Movies/Interstellar (2014)"
            }
        });

        let radarr_request = RadarrRequest::from_json(json).unwrap();

        if let RadarrRequest::Download {
            movie_file, movie, ..
        } = radarr_request.clone()
        {
            assert_eq!(
                movie_file.relative_path,
                "Interstellar.2014.UHD.BluRay.2160p.REMUX.mkv"
            );
            assert_eq!(movie.folder_path, "/Movies/Interstellar (2014)");
            assert_eq!(
                radarr_request.paths(),
                vec![(
                    "/Movies/Interstellar (2014)/Interstellar.2014.UHD.BluRay.2160p.REMUX.mkv"
                        .to_string(),
                    true
                )]
            );
        } else {
            panic!("Unexpected variant");
        }
    }

    #[test]
    fn test_from_json_movie_delete() {
        let json = serde_json::json!({
            "eventType": "MovieDelete",
            "movie": {
                "folderPath": "/Movies/Wonder Woman 1984 (2020)"
            }
        });

        let radarr_request = RadarrRequest::from_json(json).unwrap();

        if let RadarrRequest::MovieDelete { movie } = radarr_request.clone() {
            assert_eq!(movie.folder_path, "/Movies/Wonder Woman 1984 (2020)");
            assert_eq!(radarr_request.paths(), vec![(movie.folder_path, false)]);
        } else {
            panic!("Unexpected variant");
        }
    }

    #[test]
    fn test_from_json_movie_file_delete() {
        let json = serde_json::json!({
            "eventType": "MovieFileDelete",
            "movieFile": {
                "relativePath": "Tenet.2020.mkv"
            },
            "movie": {
                "folderPath": "/Movies/Tenet (2020)"
            }
        });

        let radarr_request = RadarrRequest::from_json(json).unwrap();

        if let RadarrRequest::MovieFileDelete { movie_file, movie } = radarr_request.clone() {
            assert_eq!(movie_file.relative_path, "Tenet.2020.mkv");
            assert_eq!(movie.folder_path, "/Movies/Tenet (2020)");

            assert_eq!(
                radarr_request.paths(),
                vec![("/Movies/Tenet (2020)/Tenet.2020.mkv".to_string(), false)]
            );
        } else {
            panic!("Unexpected variant");
        }
    }

    #[test]
    fn test_from_json_rename() {
        let json = serde_json::json!({
            "eventType": "Rename",
            "movie": {
                "folderPath": "/Movies/Deadpool (2016)"
            }
        });

        let radarr_request = RadarrRequest::from_json(json).unwrap();

        if let RadarrRequest::Rename { movie } = radarr_request.clone() {
            assert_eq!(movie.folder_path, "/Movies/Deadpool (2016)");
            assert_eq!(
                radarr_request.paths(),
                vec![("/Movies/Deadpool (2016)".to_string(), true)]
            );
        } else {
            panic!("Unexpected variant");
        }
    }
}
