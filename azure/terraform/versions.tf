terraform {
  required_version = ">= 1.5.0"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = ">= 4.40.0, < 5.0.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }
}

provider "azurerm" {
  features {
    resource_group {
      # `terraform destroy` removes the group even if Azure added items to it.
      prevent_deletion_if_contains_resources = false
    }
  }
  # deploy.sh registers only the providers this project needs (faster, fewer permissions).
  resource_provider_registrations = "none"
}
