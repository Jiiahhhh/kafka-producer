package kafka.producer

import grails.gorm.transactions.Transactional

@Transactional
class ProductService {

    def save(Product product) {
        product.save(flush: true, failOnError: true)
        return product
    }

    def delete(Long id) {
        Product product = Product.get(id)
        if (product) {
            product.delete(flush: true)
        }
    }
}
