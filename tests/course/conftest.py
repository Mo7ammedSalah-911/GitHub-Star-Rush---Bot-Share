import pytest

from common import ensure_stack_healthy


@pytest.fixture(autouse=True)
def stack_healthy_after_each_course_test():
    yield
    ensure_stack_healthy()
