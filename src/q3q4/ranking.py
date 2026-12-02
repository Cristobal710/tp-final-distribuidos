import heapq


# Clave con la que se ordenan las palabras de Q4. 
# Primero las que aparecen en mas articulos y, en caso de empate,
# por orden alfabetico. Sirve para tuplas y para filas WordCount.
def rank_key(item):
    return -item[1], item[0]


# Devuelve las size mejores palabras ya ordenadas, sin ordenar todas. Mantiene solo las que pueden llegar a enviarse.
def best_words(candidates, size):
    return heapq.nsmallest(size, candidates, key=rank_key)
