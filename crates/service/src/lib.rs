#[doc(hidden)]
pub mod manager;
#[doc(hidden)]
pub mod runner;

/// Settings for the service
pub mod settings;

#[cfg(test)]
mod tests {
    mod database;
    mod manager_add_event;
    #[cfg(feature = "sqlite")]
    mod runner_intent;
    mod targets;
    mod triggers;
    #[cfg(feature = "sqlite")]
    pub mod util;
}
