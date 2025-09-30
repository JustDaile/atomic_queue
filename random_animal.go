package main

import (
	"math/rand"
)

var animalSpecies = []string{
	"Lion", "Elephant", "Bear", "Zebra", "Owl", "Tiger", "Giraffe", "Monkey", "Wolf", "Fox",
}

var animalNames = []string{
	"Leo", "Ellie", "Benny", "Zara", "Ollie", "Tony", "Gerald", "Momo", "Wally", "Fiona",
}

var animalDetails = []string{
	"King of the jungle", "Never forgets", "Loves honey", "Striped beauty", "Night hunter",
	"Fast runner", "Tallest land animal", "Playful", "Pack leader", "Clever hunter",
}

// RandomAnimal returns a randomly generated Animal[string]
func RandomAnimal(order int) Animal[string] {
	nameIdx := rand.Intn(len(animalNames))
	speciesIdx := rand.Intn(len(animalSpecies))
	detailIdx := rand.Intn(len(animalDetails))
	age := rand.Intn(15) + 1 // Age between 1 and 15

	return Animal[string]{
		Order: order,
		Name:  animalNames[nameIdx] + " the " + animalSpecies[speciesIdx],
		Age:   age,
		Data:  animalDetails[detailIdx],
	}
}
