use js::prelude::Async;

use super::fut;
use crate::fnc::script::modules::impl_module_def;

pub struct Package;

impl_module_def!(
	Package,
	"auth",
	"revoke_record" => fut Async,
	"revoke_subject" => fut Async
);
