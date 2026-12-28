//! Typed hook definitions, as the Workflow SDK's `defineHook()` makes them.

use std::marker::PhantomData;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::Error;
use crate::api::{Hook, HookOptions, create_hook_with};
use crate::client::Client;
use crate::worlds::World;

/// A hook definition for payloads of type `T`: workflow code creates the
/// hook with [`create`](Self::create), and callers send it payloads with
/// [`resume`](Self::resume), both typed by the one definition, as the
/// Workflow SDK's `defineHook()` does.
///
/// ```ignore
/// static APPROVAL: workflow::TypedHook<Approval> = workflow::define_hook();
///
/// #[workflow]
/// async fn review(id: String) -> Result<bool, workflow::Error> {
///     let hook = APPROVAL.create_with(workflow::HookOptions::new().token(format!("approval:{id}")));
///     Ok(hook.await?.approved)
/// }
///
/// // In a request handler:
/// APPROVAL.resume("approval:42", &Approval { approved: true }).await?;
/// ```
pub struct TypedHook<T> {
    validate: Option<Validate<T>>,
    _payload: PhantomData<fn(T) -> T>,
}

impl<T> Clone for TypedHook<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for TypedHook<T> {}

impl<T> std::fmt::Debug for TypedHook<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TypedHook")
            .field("validated", &self.validate.is_some())
            .finish()
    }
}

/// Defines a hook for payloads of type `T`, as the Workflow SDK's
/// `defineHook()` does.
pub const fn define_hook<T>() -> TypedHook<T> {
    TypedHook {
        validate: None,
        _payload: PhantomData,
    }
}

impl<T> TypedHook<T> {
    /// Checks each payload [`resume`](Self::resume) sends before it is
    /// sent, as the Workflow SDK's `schema` option does: a payload the
    /// check refuses is not sent, and `resume` returns
    /// `Hook payload did not match the defined schema` with the check's
    /// error as its cause.
    pub const fn validate(mut self, validate: Validate<T>) -> Self {
        self.validate = Some(validate);
        self
    }
}

impl<T: Serialize + DeserializeOwned> TypedHook<T> {
    /// Creates the hook in workflow code, with a token drawn from the run's
    /// seed. Outside workflow code the hook's [`next`](Hook::next) returns
    /// a `NotInWorkflowContextError`.
    pub fn create(&self) -> Hook<T> {
        create_hook_with(HookOptions::new())
    }

    /// Creates the hook in workflow code with options. Outside workflow code
    /// the hook's [`next`](Hook::next) returns a `NotInWorkflowContextError`.
    pub fn create_with(&self, options: HookOptions) -> Hook<T> {
        create_hook_with(options)
    }

    /// Sends a payload to the hook that holds `token`, which resumes its
    /// workflow, on the World [`resume_hook`](crate::resume_hook) picks:
    /// the step's in step code, else the one
    /// [`set_world`](crate::set_world) set. Workflow code, which replays,
    /// cannot send one: it resumes hooks from its steps. Code with
    /// several Worlds sends with [`resume_on`](Self::resume_on).
    pub async fn resume(&self, token: &str, payload: &T) -> Result<(), Error> {
        self.check(payload)?;
        crate::client::default_client()?
            .resume_hook(token, payload)
            .await
    }

    /// Sends a payload to the hook that holds `token` in `world`.
    pub async fn resume_on(
        &self,
        world: &(impl World + Clone),
        token: &str,
        payload: &T,
    ) -> Result<(), Error> {
        self.check(payload)?;
        Client::new(world.clone()).resume_hook(token, payload).await
    }

    fn check(&self, payload: &T) -> Result<(), Error> {
        if crate::executor::in_workflow() {
            return Err(Error::wrong_context(
                "TypedHook::resume",
                crate::error::CallContext::NotWorkflow,
            ));
        }
        if let Some(validate) = self.validate {
            validate(payload).map_err(|error| {
                Error::new("Hook payload did not match the defined schema").with_cause(error)
            })?;
        }
        Ok(())
    }
}

/// A check of a typed hook's payload.
type Validate<T> = fn(&T) -> Result<(), Error>;
