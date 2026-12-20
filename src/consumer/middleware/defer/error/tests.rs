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

/// A handler error keeps its category, for every category. A failed step of
/// the layer retries only when it is transient, and is terminal otherwise.
#[test]
fn handler_errors_keep_their_category_and_failed_steps_never_reject() {
    for &category in ErrorCategory::VARIANTS {
        let step = match category {
            ErrorCategory::Transient => ErrorCategory::Transient,
            ErrorCategory::Permanent | ErrorCategory::Terminal => ErrorCategory::Terminal,
        };
        let cases = [
            (Error::Handler(TestError(category)), category),
            (Error::Rejected(TestError(category), ()), category),
            (Error::Store(TestError(category)), step),
            (Error::Timer(Box::new(TestError(category))), step),
            (Error::Loader(TestError(category)), step),
        ];
        for (error, expected) in cases {
            assert_eq!(error.classify_error(), expected, "{error:?}");
        }
    }
    for error in [
        CompactDateTimeError::OutOfRange,
        CompactDateTimeError::PastDateTime,
    ] {
        let error = Error::CompactTime(error);
        assert_eq!(error.classify_error(), ErrorCategory::Terminal, "{error:?}");
    }
}
