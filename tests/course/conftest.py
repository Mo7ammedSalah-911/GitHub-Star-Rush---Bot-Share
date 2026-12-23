import pytest

from common import ensure_isolated_test_stack, ensure_stack_healthy


@pytest.fixture(autouse=True)
def stack_healthy_after_each_course_test():
    ensure_isolated_test_stack()
    yield
    ensure_stack_healthy()
