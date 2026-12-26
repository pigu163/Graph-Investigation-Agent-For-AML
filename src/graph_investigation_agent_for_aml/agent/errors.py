"""Small exceptions shared by Agent adapters and graph nodes."""


class ModelBudgetExceeded(Exception):
    """The model request allowance for this run has been used."""
