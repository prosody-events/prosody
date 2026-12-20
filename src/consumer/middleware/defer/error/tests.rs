use super::*;
use strum::VariantArray;

/// A test error of a fixed category.
#[derive(Debug, thiserror::Error)]
#[error("test error")]
struct TestError(ErrorCategory);

impl ClassifyError for TestError {
    fn classify_error(&self) -> ErrorCategory {
        self.0
    }
}

/// A `DeferError` whose completion `()` can build each variant.
type Error = DeferError<TestError, TestError, TestError, ()>;

/// Each error takes the category of its source, for every category.
/// `in_fire` keeps a handler error, and marks a failed step, which is then
/// transient or terminal, never permanent.
#[test]
fn errors_keep_their_category_and_fire_steps_never_reject() {
    for &category in ErrorCategory::VARIANTS {
        let step = match category {
            ErrorCategory::Transient => ErrorCategory::Transient,
            ErrorCategory::Permanent | ErrorCategory::Terminal => ErrorCategory::Terminal,
        };
        let handlers = [
            Error::Handler(TestError(category)),
            Error::Rejected(TestError(category), ()),
        ];
        for error in handlers {
            assert_eq!(error.classify_error(), category, "{error:?}");
            let error = error.in_fire();
            assert!(!matches!(error, Error::Fire(_)), "{error:?}");
            assert_eq!(error.classify_error(), category, "{error:?}");
        }
        let steps = [
            Error::Store(TestError(category)),
            Error::Timer(Box::new(TestError(category))),
            Error::Loader(TestError(category)),
        ];
        for error in steps {
            assert_eq!(error.classify_error(), category, "{error:?}");
            let error = error.in_fire().in_fire();
            assert!(matches!(error, Error::Fire(_)), "{error:?}");
            assert_eq!(error.classify_error(), step, "{error:?}");
        }
    }
    for error in [
        CompactDateTimeError::OutOfRange,
        CompactDateTimeError::PastDateTime,
    ] {
        let error = Error::CompactTime(error);
        assert_eq!(
            error.classify_error(),
            ErrorCategory::Permanent,
            "{error:?}"
        );
        let error = error.in_fire();
        assert_eq!(error.classify_error(), ErrorCategory::Terminal, "{error:?}");
    }
}
