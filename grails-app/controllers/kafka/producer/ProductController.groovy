package kafka.producer

import grails.converters.JSON
import grails.validation.ValidationException
import groovy.util.logging.Slf4j
import static org.springframework.http.HttpStatus.*

@Slf4j
class ProductController {

    def kafkaProduceService
    def productService

    def index(Integer max) {
        params.max = Math.min(max ?: 10, 100)
        respond Product.list(params), model:[productCount: Product.count()]
    }

    def show(Long id) {
        respond Product.get(id)
    }

    def create() {
        respond new Product(params)
    }

    def save(Product product) {
        if (product == null) {
            notFound()
            return
        }

        try {
            productService.save(product)
        } catch (ValidationException e) {
            respond product.errors, view:'create'
            return
        }

        def data = [:]
        data.action = "CREATE"
        data.data = product

        JSON value = data as JSON
        println("[CREATE] Publishing product: ${product.name} (ID: ${product.id})")
        kafkaProduceService.produceActivity(value.toString())

        request.withFormat {
            form multipartForm {
                flash.message = message(code: 'default.created.message', args: [message(code: 'product.label', default: 'Product'), product.id])
                redirect product
            }
            '*' { respond product, [status: CREATED] }
        }
    }

    def edit(Long id) {
        respond Product.get(id)
    }

    def update(Product product) {
        if (product == null) {
            notFound()
            return
        }

        try {
            productService.save(product)
        } catch (ValidationException e) {
            respond product.errors, view:'edit'
            return
        }

        def data = [:]
        data.action = "UPDATE"
        data.data = product

        JSON value = data as JSON
        println("[UPDATE] Publishing product: ${product.name} (ID: ${product.id})")
        kafkaProduceService.produceActivity(value.toString())

        request.withFormat {
            form multipartForm {
                flash.message = message(code: 'default.updated.message', args: [message(code: 'product.label', default: 'Product'), product.id])
                redirect product
            }
            '*'{ respond product, [status: OK] }
        }
    }

    def delete(Long id) {
        if (id == null) {
            notFound()
            return
        }

        Product product = Product.findById(id)

        productService.delete(id)
        def data = [:]
        data.action = "DELETE"
        data.data = product

        JSON value = data as JSON
        println("[DELETE] Publishing product: ${product?.name} (ID: ${id})")
        kafkaProduceService.produceActivity(value.toString())

        request.withFormat {
            form multipartForm {
                flash.message = message(code: 'default.deleted.message', args: [message(code: 'product.label', default: 'Product'), id])
                redirect action:"index", method:"GET"
            }
            '*'{ render status: NO_CONTENT }
        }
    }

    protected void notFound() {
        request.withFormat {
            form multipartForm {
                flash.message = message(code: 'default.not.found.message', args: [message(code: 'product.label', default: 'Product'), params.id])
                redirect action: "index", method: "GET"
            }
            '*'{ render status: NOT_FOUND }
        }
    }
}