import burmese


def test_native_module_imports():
    assert burmese.__version__ == burmese._native.version()
    assert burmese.__version__  # non-empty
