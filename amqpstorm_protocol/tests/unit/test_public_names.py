import unittest

from amqpstorm_protocol import encoding
from amqpstorm_protocol import exception
from amqpstorm_protocol import framing
from amqpstorm_protocol import spec

_MODULES = (encoding, exception, framing, spec)


class PublicNamesTests(unittest.TestCase):
    """__all__ is the supported API of each module."""

    def test_every_listed_name_exists_once(self):
        for module in _MODULES:
            with self.subTest(module=module.__name__):
                self.assertCountEqual(set(module.__all__), module.__all__)
                self.assertEqual([], [n for n in module.__all__ if not hasattr(module, n)])

    def test_every_public_definition_is_listed(self):
        for module in _MODULES:
            with self.subTest(module=module.__name__):
                defined = {
                    name
                    for name, value in vars(module).items()
                    if not name.startswith("_")
                    and getattr(value, "__module__", None) == module.__name__
                }
                self.assertEqual(set(), defined - set(module.__all__))

    def test_every_spec_constant_is_listed(self):
        constants = {name for name in vars(spec) if name.isupper() and not name.startswith("_")}
        self.assertEqual(set(), constants - set(spec.__all__))

    def test_struct_helpers_are_not_public(self):
        self.assertEqual([], [n for n in encoding.__all__ if n.startswith("PACK_")])


if __name__ == "__main__":
    unittest.main()
